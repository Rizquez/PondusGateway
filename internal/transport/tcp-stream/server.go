package tcpstream

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"pondus-gateway/internal/control/admission"
	"pondus-gateway/internal/domain"
	"pondus-gateway/internal/execution/continuous"
	"pondus-gateway/internal/transport/stream"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrInvalidConfig = errors.New("invalid TCP stream configuration")
	ErrNilEngine     = errors.New("stream engine is required")
	ErrServing       = errors.New("TCP stream server is already serving")
	ErrListener      = errors.New("listener is required")

	nextTCPOwnerID atomic.Uint64
)

type Engine interface {
	Submit(ownerID string, operation domain.Operation) (admission.Decision, <-chan continuous.Result, error)
	CancelOwner(ownerID string) error
}

type Config struct {
	MaxConnections  int
	MaxInFlight     int
	MaxMessageBytes int
	OutgoingQueue   int
	ReadTimeout     time.Duration
	IdleTimeout     time.Duration
	WriteTimeout    time.Duration
}

type Server struct {
	config  Config
	engine  Engine
	serving atomic.Bool
}

type outbound struct {
	message           stream.Message
	finishedRequestID string
}

type peer struct {
	server     *Server
	connection net.Conn
	ownerID    string
	ctx        context.Context
	cancel     context.CancelFunc
	messages   chan outbound
	mutex      sync.Mutex
	inflight   map[string]struct{}
	slots      chan struct{}
}

type probeResult struct {
	value byte
	read  bool
	err   error
}

func (config Config) Validate() error {
	if config.MaxConnections <= 0 || config.MaxMessageBytes <= 0 || config.OutgoingQueue <= 0 ||
		config.MaxInFlight < 0 || config.ReadTimeout < 0 || config.IdleTimeout < 0 || config.WriteTimeout <= 0 {
		return ErrInvalidConfig
	}
	return nil
}

func New(config Config, engine Engine) (*Server, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}

	if engine == nil {
		return nil, ErrNilEngine
	}

	return &Server{config: config, engine: engine}, nil
}

func (server *Server) Serve(ctx context.Context, listener net.Listener) error {
	if !server.serving.CompareAndSwap(false, true) {
		return ErrServing
	}

	if listener == nil {
		return ErrListener
	}

	connections := make(map[net.Conn]struct{})
	var connectionsMutex sync.Mutex
	var handlers sync.WaitGroup
	capacity := make(chan struct{}, server.config.MaxConnections)
	stopped := make(chan struct{})

	go func() {
		select {
		case <-ctx.Done():
			_ = listener.Close()
		case <-stopped:
		}
	}()
	defer close(stopped)

	var acceptError error
	for {
		connection, err := listener.Accept()

		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, net.ErrClosed) {
				acceptError = err
			}
			break
		}

		if ctx.Err() != nil {
			_ = connection.Close()
			break
		}

		select {
		case capacity <- struct{}{}:
			connectionsMutex.Lock()
			connections[connection] = struct{}{}
			connectionsMutex.Unlock()

			handlers.Go(func() {
				defer func() {
					_ = connection.Close()
					connectionsMutex.Lock()
					delete(connections, connection)
					connectionsMutex.Unlock()
					<-capacity
				}()
				server.handle(ctx, connection)
			})
		default:
			_ = connection.Close()
		}
	}

	connectionsMutex.Lock()
	for connection := range connections {
		_ = connection.Close()
	}

	connectionsMutex.Unlock()
	handlers.Wait()
	return acceptError
}

func (server *Server) handle(ctx context.Context, connection net.Conn) {
	connectionCtx, cancel := context.WithCancel(ctx)
	connectionOwner := "tcp-" + strconv.FormatUint(nextTCPOwnerID.Add(1), 10)
	observer := &peer{
		server:     server,
		connection: connection,
		ownerID:    connectionOwner,
		ctx:        connectionCtx,
		cancel:     cancel,
		messages:   make(chan outbound, server.config.OutgoingQueue),
		inflight:   make(map[string]struct{}),
	}
	if server.config.MaxInFlight > 0 {
		observer.slots = make(chan struct{}, server.config.MaxInFlight)
	}

	var writer sync.WaitGroup
	writer.Go(func() {
		observer.writeResponses()
	})

	observer.readRequests()
	cancel()
	_ = connection.Close()
	if transientEngine, ok := server.engine.(interface{ CancelTransientOwner(string) error }); ok {
		_ = transientEngine.CancelTransientOwner(connectionOwner)
	} else {
		_ = server.engine.CancelOwner(connectionOwner)
	}
	writer.Wait()
}

func (peer *peer) enqueue(response outbound) bool {
	select {
	case <-peer.ctx.Done():
		return false
	default:
	}

	select {
	case <-peer.ctx.Done():
		return false
	case peer.messages <- response:
		return true
	default:
		peer.cancel()
		_ = peer.connection.Close()
		return false
	}
}

func (peer *peer) writeResponses() {
	for {
		select {
		case <-peer.ctx.Done():
			return
		case response := <-peer.messages:
			if err := peer.connection.SetWriteDeadline(time.Now().Add(peer.server.config.WriteTimeout)); err != nil {
				peer.cancel()
				_ = peer.connection.Close()
				return
			}

			if response.finishedRequestID != "" {
				peer.mutex.Lock()
			}

			if err := stream.Encode(peer.connection, response.message); err != nil {
				if response.finishedRequestID != "" {
					peer.mutex.Unlock()
				}

				peer.cancel()
				_ = peer.connection.Close()
				return
			}

			if response.finishedRequestID != "" {
				delete(peer.inflight, response.finishedRequestID)
				if err := peer.setReadDeadlineLocked(); err != nil {
					peer.mutex.Unlock()
					peer.cancel()
					_ = peer.connection.Close()
					return
				}
				peer.releaseReadSlot()
				peer.mutex.Unlock()
			}
		}
	}
}

func (peer *peer) acquireReadSlot(reader *bufio.Reader) (byte, bool, bool) {
	if peer.slots == nil {
		return 0, false, true
	}

	if len(peer.slots) < cap(peer.slots) {
		return 0, false, peer.waitForReadSlot()
	}

	probe := make(chan probeResult, 1)
	go func() {
		if reader.Buffered() > 0 {
			value, err := reader.ReadByte()
			probe <- probeResult{value: value, read: err == nil, err: err}
			return
		}

		var one [1]byte
		count, err := peer.connection.Read(one[:])
		probe <- probeResult{value: one[0], read: count == 1, err: err}
	}()

	var outcome probeResult
	select {
	case <-peer.ctx.Done():
		_ = peer.connection.Close()
		<-probe
		return 0, false, false
	case outcome = <-probe:
		if outcome.err != nil {
			return 0, false, false
		}
		if !peer.waitForReadSlot() {
			return 0, false, false
		}
	case peer.slots <- struct{}{}:
		_ = peer.connection.SetReadDeadline(time.Now())
		outcome = <-probe
		if outcome.err != nil {
			if networkError, ok := outcome.err.(net.Error); !ok || !networkError.Timeout() {
				peer.releaseReadSlot()
				return 0, false, false
			}
		}
	}

	return outcome.value, outcome.read, true
}

func (peer *peer) waitForReadSlot() bool {
	select {
	case <-peer.ctx.Done():
		return false
	case peer.slots <- struct{}{}:
		return true
	}
}

func (peer *peer) releaseReadSlot() {
	if peer.slots != nil {
		<-peer.slots
	}
}

func (peer *peer) setReadDeadlineLocked() error {
	var timeout time.Duration
	if peer.server.config.ReadTimeout > 0 {
		timeout = peer.server.config.ReadTimeout
	}
	if len(peer.inflight) == 0 && peer.server.config.IdleTimeout > 0 &&
		(timeout == 0 || peer.server.config.IdleTimeout < timeout) {
		timeout = peer.server.config.IdleTimeout
	}
	if timeout == 0 {
		return peer.connection.SetReadDeadline(time.Time{})
	}
	return peer.connection.SetReadDeadline(time.Now().Add(timeout))
}

func (peer *peer) readRequests() {
	reader := bufio.NewReader(peer.connection)
	for {
		prefix, hasPrefix, acquired := peer.acquireReadSlot(reader)
		if !acquired {
			return
		}

		peer.mutex.Lock()
		deadlineError := peer.setReadDeadlineLocked()
		peer.mutex.Unlock()
		if deadlineError != nil {
			peer.releaseReadSlot()
			return
		}

		var line []byte
		var err error
		if hasPrefix {
			var rest []byte
			rest, err = readLine(reader, peer.server.config.MaxMessageBytes-1)
			if err == nil {
				line = append([]byte{prefix}, rest...)
			}
		} else {
			line, err = readLine(reader, peer.server.config.MaxMessageBytes)
		}
		if err != nil {
			peer.releaseReadSlot()
			return
		}

		request, err := stream.Decode(line)
		if err != nil || request.Type != stream.TypeSubmit {
			peer.releaseReadSlot()
			if !peer.enqueue(outbound{message: protocolError("", "invalid_request", "expected a valid submit message")}) {
				return
			}
			continue
		}

		if !peer.reserveRequestID(request.RequestID) {
			peer.releaseReadSlot()
			if !peer.enqueue(outbound{message: protocolError("", "duplicate_request", "request_id already in flight")}) {
				return
			}
			continue
		}

		decision, resultChannel, submitError := peer.server.engine.Submit(peer.ownerID, request.Operation.Domain())
		if submitError != nil {
			if !peer.enqueue(outbound{
				message:           protocolError(request.RequestID, "admission_error", submitError.Error()),
				finishedRequestID: request.RequestID,
			}) {
				return
			}
			continue
		}

		admissionMessage := stream.Message{
			Type:        stream.TypeAdmission,
			RequestID:   request.RequestID,
			OperationID: request.Operation.ID,
			Decision:    string(decision),
		}

		if decision == admission.Rejected {
			if !peer.enqueue(outbound{message: admissionMessage, finishedRequestID: request.RequestID}) {
				return
			}
			continue
		}

		if !peer.enqueue(outbound{message: admissionMessage}) {
			return
		}

		go peer.forwardResult(request.RequestID, request.Operation.ID, resultChannel)
	}
}

func (peer *peer) reserveRequestID(requestID string) bool {
	peer.mutex.Lock()
	defer peer.mutex.Unlock()

	if _, exists := peer.inflight[requestID]; exists {
		return false
	}

	peer.inflight[requestID] = struct{}{}
	if err := peer.setReadDeadlineLocked(); err != nil {
		peer.cancel()
		_ = peer.connection.Close()
		return false
	}
	return true
}

func (peer *peer) forwardResult(requestID string, operationID string, results <-chan continuous.Result) {
	select {
	case <-peer.ctx.Done():
		return
	case result, open := <-results:
		if !open {
			peer.enqueue(outbound{
				message:           protocolError(requestID, "execution_error", "missing operation result"),
				finishedRequestID: requestID,
			})
			return
		}

		resultMessage := stream.Message{
			Type:        stream.TypeResult,
			RequestID:   requestID,
			OperationID: operationID,
			Decision:    string(result.Decision),
			State:       string(result.State),
		}

		if result.Err != nil {
			resultMessage.Error = &stream.Failure{
				Code:    "execution_error",
				Message: result.Err.Error(),
			}
		}

		peer.enqueue(outbound{
			message:           resultMessage,
			finishedRequestID: requestID,
		})
	}
}

func protocolError(requestID string, code string, message string) stream.Message {
	return stream.Message{
		Type:      stream.TypeError,
		RequestID: requestID,
		Error: &stream.Failure{
			Code:    code,
			Message: message,
		},
	}
}

func readLine(reader *bufio.Reader, maxBytes int) ([]byte, error) {
	var message []byte
	for {
		fragment, err := reader.ReadSlice('\n')
		if len(message)+len(fragment) > maxBytes {
			return nil, fmt.Errorf("message too large")
		}

		message = append(message, fragment...)
		if err == nil {
			return message, nil
		}

		if !errors.Is(err, bufio.ErrBufferFull) {
			return nil, err
		}
	}
}
