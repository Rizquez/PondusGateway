package tcpstream

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"pondus-gateway/internal/control/admission"
	"pondus-gateway/internal/domain"
	"pondus-gateway/internal/execution/continuous"
	"pondus-gateway/internal/transport/stream"
	"sync"
	"testing"
	"time"
)

type controlledExecutor struct {
	started chan string
	mutex   sync.Mutex
	release map[string]chan struct{}
}

func newControlledExecutor() *controlledExecutor {
	return &controlledExecutor{
		started: make(chan string, 16),
		release: make(map[string]chan struct{}),
	}
}

func (executor *controlledExecutor) Execute(ctx context.Context, operation domain.Operation) error {
	executor.mutex.Lock()
	release := make(chan struct{})
	executor.release[operation.ID] = release
	executor.mutex.Unlock()

	executor.started <- operation.ID
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-release:
		return nil
	}
}

func (executor *controlledExecutor) finish(operationID string) {
	executor.mutex.Lock()
	defer executor.mutex.Unlock()
	close(executor.release[operationID])
}

func startTestServer(
	t *testing.T,
	limits domain.Limits,
	executor *controlledExecutor,
) (*Server, *admission.Controller, *continuous.Coordinator, string, func()) {
	t.Helper()

	controller, err := admission.New(limits)
	if err != nil {
		t.Fatalf("create admission controller: %v", err)
	}

	coordinator, err := continuous.New(controller, executor)
	if err != nil {
		t.Fatalf("create continuous coordinator: %v", err)
	}
	if err := coordinator.Start(); err != nil {
		t.Fatalf("start coordinator: %v", err)
	}

	server, err := New(Config{
		MaxConnections:  4,
		MaxMessageBytes: 4096,
		OutgoingQueue:   16,
		ReadTimeout:     5 * time.Second,
		WriteTimeout:    time.Second,
	}, coordinator)
	if err != nil {
		t.Fatalf("create TCP stream server: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on TCP: %v", err)
	}

	serverContext, cancelServer := context.WithCancel(context.Background())
	serverFinished := make(chan error, 1)
	go func() {
		serverFinished <- server.Serve(serverContext, listener)
	}()

	cleanup := func() {
		cancelServer()
		_ = listener.Close()
		select {
		case serveError := <-serverFinished:
			if serveError != nil {
				t.Errorf("TCP server returned unexpected error: %v", serveError)
			}
		case <-time.After(3 * time.Second):
			t.Error("TCP server did not stop within deadline")
		}
		closeContext, cancelClose := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancelClose()
		if closeError := coordinator.Close(closeContext); closeError != nil {
			t.Errorf("coordinator did not close cleanly: %v", closeError)
		}
	}

	return server, controller, coordinator, listener.Addr().String(), cleanup
}

func connectTestClient(t *testing.T, address string) (net.Conn, *bufio.Reader) {
	t.Helper()
	connection, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		t.Fatalf("connect TCP client: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return connection, bufio.NewReader(connection)
}

func sendOperation(t *testing.T, connection net.Conn, requestID, operationID string) {
	t.Helper()
	message := stream.Message{
		Type:      stream.TypeSubmit,
		RequestID: requestID,
		Operation: &stream.Operation{
			ID:       operationID,
			ClientID: "test-client",
			Type:     "sleep",
			Cost:     1,
		},
	}
	if err := stream.Encode(connection, message); err != nil {
		t.Fatalf("send request %q: %v", requestID, err)
	}
}

func readMessage(t *testing.T, connection net.Conn, reader *bufio.Reader) stream.Message {
	t.Helper()
	if err := connection.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set TCP read deadline: %v", err)
	}

	line, err := reader.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read response: %v", err)
	}

	message, err := stream.Decode(line)
	if err != nil {
		t.Fatalf("decode response %q: %v", line, err)
	}

	return message
}

func assertAdmission(t *testing.T, message stream.Message, requestID, operationID, decision string) {
	t.Helper()
	if message.Type != stream.TypeAdmission ||
		message.RequestID != requestID ||
		message.OperationID != operationID ||
		message.Decision != decision {
		t.Fatalf(
			"admission = %+v; want type=admission request=%q operation=%q decision=%q",
			message, requestID, operationID, decision,
		)
	}
}

func awaitExecutorStart(t *testing.T, executor *controlledExecutor, operationID string) {
	t.Helper()
	select {
	case startedOperationID := <-executor.started:
		if startedOperationID != operationID {
			t.Fatalf("executor started %q; want %q", startedOperationID, operationID)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("executor did not start operation %q", operationID)
	}
}

func TestServerPersistentConnectionPreservesAdmissionResultOrder(t *testing.T) {
	executor := newControlledExecutor()
	_, _, _, address, cleanup := startTestServer(t, domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  2,
	}, executor)
	defer cleanup()

	connection, reader := connectTestClient(t, address)
	sendOperation(t, connection, "request-first", "operation-first")
	assertAdmission(t, readMessage(t, connection, reader), "request-first", "operation-first", "started")
	awaitExecutorStart(t, executor, "operation-first")

	sendOperation(t, connection, "request-second", "operation-second")
	assertAdmission(t, readMessage(t, connection, reader), "request-second", "operation-second", "queued")

	executor.finish("operation-first")
	firstResult := readMessage(t, connection, reader)
	if firstResult.Type != stream.TypeResult || firstResult.RequestID != "request-first" || firstResult.State != "completed" {
		t.Fatalf("first result = %+v; want completed request-first", firstResult)
	}

	awaitExecutorStart(t, executor, "operation-second")
	executor.finish("operation-second")
	secondResult := readMessage(t, connection, reader)
	if secondResult.Type != stream.TypeResult ||
		secondResult.RequestID != "request-second" ||
		secondResult.State != "completed" ||
		secondResult.Decision != "queued" {
		t.Fatalf("second result = %+v; want completed request-second with queued decision", secondResult)
	}
}

func TestServerSharesBudgetAcrossConnections(t *testing.T) {
	executor := newControlledExecutor()
	_, controller, _, address, cleanup := startTestServer(t, domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  2,
	}, executor)
	defer cleanup()

	firstConnection, firstReader := connectTestClient(t, address)
	secondConnection, secondReader := connectTestClient(t, address)

	sendOperation(t, firstConnection, "first-request", "first-operation")
	assertAdmission(t, readMessage(t, firstConnection, firstReader), "first-request", "first-operation", "started")
	awaitExecutorStart(t, executor, "first-operation")

	sendOperation(t, secondConnection, "second-request", "second-operation")
	assertAdmission(t, readMessage(t, secondConnection, secondReader), "second-request", "second-operation", "queued")

	active, queued, used := controller.Snapshot()
	if active != 1 || queued != 1 || used != 1 {
		t.Fatalf("shared snapshot = (%d, %d, %d); want (1, 1, 1)", active, queued, used)
	}

	executor.finish("first-operation")
	firstResult := readMessage(t, firstConnection, firstReader)
	if firstResult.State != "completed" {
		t.Fatalf("first result state = %q; want completed", firstResult.State)
	}

	awaitExecutorStart(t, executor, "second-operation")
	executor.finish("second-operation")
	secondResult := readMessage(t, secondConnection, secondReader)
	if secondResult.State != "completed" {
		t.Fatalf("second result state = %q; want completed", secondResult.State)
	}
}

func TestServerDisconnectCancelsOnlyItsOwner(t *testing.T) {
	executor := newControlledExecutor()
	_, _, _, address, cleanup := startTestServer(t, domain.Limits{
		MaxConcurrent: 2,
		MaxCapacity:   2,
		MaxQueueSize:  2,
	}, executor)
	defer cleanup()

	firstConnection, firstReader := connectTestClient(t, address)
	secondConnection, secondReader := connectTestClient(t, address)

	sendOperation(t, firstConnection, "first-request", "first-operation")
	assertAdmission(t, readMessage(t, firstConnection, firstReader), "first-request", "first-operation", "started")
	awaitExecutorStart(t, executor, "first-operation")

	sendOperation(t, secondConnection, "second-request", "second-operation")
	assertAdmission(t, readMessage(t, secondConnection, secondReader), "second-request", "second-operation", "started")
	awaitExecutorStart(t, executor, "second-operation")

	if err := firstConnection.Close(); err != nil {
		t.Fatalf("disconnect first owner: %v", err)
	}
	executor.finish("second-operation")
	result := readMessage(t, secondConnection, secondReader)
	if result.RequestID != "second-request" || result.State != "completed" {
		t.Fatalf("remaining owner result = %+v; want completed second-request", result)
	}
}

func TestServerDuplicateRequestIDAndReuseAfterResult(t *testing.T) {
	executor := newControlledExecutor()
	_, _, _, address, cleanup := startTestServer(t, domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  2,
	}, executor)
	defer cleanup()

	connection, reader := connectTestClient(t, address)
	sendOperation(t, connection, "reusable-request", "first-operation")
	assertAdmission(t, readMessage(t, connection, reader), "reusable-request", "first-operation", "started")
	awaitExecutorStart(t, executor, "first-operation")

	sendOperation(t, connection, "reusable-request", "duplicate-operation")
	duplicateResponse := readMessage(t, connection, reader)
	if duplicateResponse.Type != stream.TypeError || duplicateResponse.Error == nil || duplicateResponse.Error.Code != "duplicate_request" {
		t.Fatalf("duplicate request response = %+v; want duplicate_request error", duplicateResponse)
	}
	if duplicateResponse.RequestID != "" {
		t.Fatalf("duplicate response request_id = %q; want empty to avoid confusing the original request", duplicateResponse.RequestID)
	}

	executor.finish("first-operation")
	firstResult := readMessage(t, connection, reader)
	if firstResult.Type != stream.TypeResult || firstResult.State != "completed" {
		t.Fatalf("first result = %+v; want completed", firstResult)
	}

	sendOperation(t, connection, "reusable-request", "second-operation")
	assertAdmission(t, readMessage(t, connection, reader), "reusable-request", "second-operation", "started")
	awaitExecutorStart(t, executor, "second-operation")
	executor.finish("second-operation")
	secondResult := readMessage(t, connection, reader)
	if secondResult.Type != stream.TypeResult || secondResult.State != "completed" {
		t.Fatalf("second result = %+v; want completed", secondResult)
	}
}

func TestServerRejectsInvalidMessagesWithoutClosingConnection(t *testing.T) {
	executor := newControlledExecutor()
	_, _, _, address, cleanup := startTestServer(t, domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  1,
	}, executor)
	defer cleanup()

	connection, reader := connectTestClient(t, address)
	if _, err := fmt.Fprint(connection, "{\"type\":\"unrecognized\"}\n"); err != nil {
		t.Fatalf("send invalid message: %v", err)
	}
	response := readMessage(t, connection, reader)
	if response.Type != stream.TypeError || response.Error == nil || response.Error.Code != "invalid_request" {
		t.Fatalf("invalid message response = %+v; want invalid_request error", response)
	}

	sendOperation(t, connection, "valid-request", "valid-operation")
	assertAdmission(t, readMessage(t, connection, reader), "valid-request", "valid-operation", "started")
	awaitExecutorStart(t, executor, "valid-operation")
	executor.finish("valid-operation")
	result := readMessage(t, connection, reader)
	if result.State != "completed" {
		t.Fatalf("result state = %q; want completed", result.State)
	}
}

func TestServerConfigValidation(t *testing.T) {
	invalidConfigs := []struct {
		name   string
		config Config
	}{
		{name: "zero connections", config: Config{MaxMessageBytes: 32, OutgoingQueue: 1, ReadTimeout: time.Second, WriteTimeout: time.Second}},
		{name: "zero maximum message size", config: Config{MaxConnections: 1, OutgoingQueue: 1, ReadTimeout: time.Second, WriteTimeout: time.Second}},
		{name: "zero outgoing queue", config: Config{MaxConnections: 1, MaxMessageBytes: 32, ReadTimeout: time.Second, WriteTimeout: time.Second}},
		{name: "negative read timeout", config: Config{MaxConnections: 1, MaxMessageBytes: 32, OutgoingQueue: 1, ReadTimeout: -time.Second, WriteTimeout: time.Second}},
		{name: "zero write timeout", config: Config{MaxConnections: 1, MaxMessageBytes: 32, OutgoingQueue: 1, ReadTimeout: time.Second}},
	}
	for _, scenario := range invalidConfigs {
		t.Run(scenario.name, func(t *testing.T) {
			if err := scenario.config.Validate(); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Validate() error = %v; want ErrInvalidConfig", err)
			}
		})
	}
}

func TestServerAllowsDisabledReadTimeout(t *testing.T) {
	config := Config{
		MaxConnections:  1,
		MaxMessageBytes: 4096,
		OutgoingQueue:   4,
		ReadTimeout:     0,
		WriteTimeout:    time.Second,
	}

	if err := config.Validate(); err != nil {
		t.Fatalf("Validate() = %v; want nil for disabled read timeout", err)
	}

	executor := newControlledExecutor()
	controller, err := admission.New(domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  1,
	})
	if err != nil {
		t.Fatalf("create Controller: %v", err)
	}

	coordinator, err := continuous.New(controller, executor)
	if err != nil {
		t.Fatalf("create Coordinator: %v", err)
	}
	if err := coordinator.Start(); err != nil {
		t.Fatalf("start Coordinator: %v", err)
	}

	server, err := New(config, coordinator)
	if err != nil {
		t.Fatalf("create TCP server: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on TCP: %v", err)
	}

	serverContext, cancelServer := context.WithCancel(context.Background())
	serverFinished := make(chan error, 1)
	go func() { serverFinished <- server.Serve(serverContext, listener) }()
	defer func() {
		cancelServer()
		_ = listener.Close()
		select {
		case serverError := <-serverFinished:
			if serverError != nil {
				t.Errorf("Serve() = %v; want nil", serverError)
			}
		case <-time.After(3 * time.Second):
			t.Error("Serve() did not terminate")
		}
		closeContext, cancelClose := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancelClose()

		if closeError := coordinator.Close(closeContext); closeError != nil {
			t.Errorf("Close() = %v; want nil", closeError)
		}
	}()

	connection, reader := connectTestClient(t, listener.Addr().String())
	sendOperation(t, connection, "long-wait-request", "long-wait-operation")
	assertAdmission(t, readMessage(t, connection, reader), "long-wait-request", "long-wait-operation", "started")
	awaitExecutorStart(t, executor, "long-wait-operation")

	time.Sleep(100 * time.Millisecond)
	executor.finish("long-wait-operation")
	result := readMessage(t, connection, reader)
	if result.State != "completed" {
		t.Fatalf("result State = %q; want completed", result.State)
	}
}

type cancellationResistantExecutor struct {
	started   chan string
	cancelled chan string
	mutex     sync.Mutex
	releases  map[string]chan struct{}
}

func newCancellationResistantExecutor() *cancellationResistantExecutor {
	return &cancellationResistantExecutor{
		started:   make(chan string, 8),
		cancelled: make(chan string, 8),
		releases:  make(map[string]chan struct{}),
	}
}

func (executor *cancellationResistantExecutor) Execute(ctx context.Context, operation domain.Operation) error {
	release := make(chan struct{})
	executor.mutex.Lock()
	executor.releases[operation.ID] = release
	executor.mutex.Unlock()

	executor.started <- operation.ID

	select {
	case <-ctx.Done():
		executor.cancelled <- operation.ID
		<-release
		return ctx.Err()
	case <-release:
		return nil
	}
}

func (executor *cancellationResistantExecutor) release(operationID string) {
	executor.mutex.Lock()
	defer executor.mutex.Unlock()

	close(executor.releases[operationID])
}

func assertExecutorEvent(t *testing.T, events <-chan string, expectedOperationID string) {
	t.Helper()

	select {
	case operationID := <-events:
		if operationID != expectedOperationID {
			t.Fatalf("executor event operation = %q; want %q", operationID, expectedOperationID)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("executor event for %q was not received", expectedOperationID)
	}
}

func assertControllerSnapshotEventually(
	t *testing.T,
	controller *admission.Controller,
	expectedActive int,
	expectedQueued int,
	expectedUsed uint64,
) {
	t.Helper()

	deadline := time.After(2 * time.Second)
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()

	for {
		active, queued, used := controller.Snapshot()
		if active == expectedActive && queued == expectedQueued && used == expectedUsed {
			return
		}

		select {
		case <-deadline:
			t.Fatalf(
				"Controller.Snapshot() = (%d, %d, %d); want (%d, %d, %d)",
				active, queued, used, expectedActive, expectedQueued, expectedUsed,
			)
		case <-poll.C:
		}
	}
}

func TestServerDisconnectKeepsReservationUntilExecutorReturns(t *testing.T) {
	executor := newCancellationResistantExecutor()
	controller, err := admission.New(domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  3,
	})
	if err != nil {
		t.Fatalf("create Controller: %v", err)
	}

	coordinator, err := continuous.New(controller, executor)
	if err != nil {
		t.Fatalf("create Coordinator: %v", err)
	}
	if err := coordinator.Start(); err != nil {
		t.Fatalf("start Coordinator: %v", err)
	}

	server, err := New(Config{
		MaxConnections:  3,
		MaxMessageBytes: 4096,
		OutgoingQueue:   16,
		WriteTimeout:    time.Second,
	}, coordinator)
	if err != nil {
		t.Fatalf("create TCP stream server: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	serverContext, cancelServer := context.WithCancel(context.Background())
	serverFinished := make(chan error, 1)
	go func() {
		serverFinished <- server.Serve(serverContext, listener)
	}()

	defer func() {
		cancelServer()
		_ = listener.Close()
		select {
		case serveError := <-serverFinished:
			if serveError != nil {
				t.Errorf("Serve() = %v; want nil", serveError)
			}
		case <-time.After(3 * time.Second):
			t.Error("Serve() did not terminate")
		}

		closeContext, cancelClose := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancelClose()
		if closeError := coordinator.Close(closeContext); closeError != nil {
			t.Errorf("Coordinator.Close() = %v; want nil", closeError)
		}
	}()

	disconnectingConnection, disconnectingReader := connectTestClient(t, listener.Addr().String())
	remainingConnection, remainingReader := connectTestClient(t, listener.Addr().String())

	sendOperation(t, disconnectingConnection, "running-request", "running-operation")
	assertAdmission(t, readMessage(t, disconnectingConnection, disconnectingReader), "running-request", "running-operation", "started")
	assertExecutorEvent(t, executor.started, "running-operation")

	sendOperation(t, disconnectingConnection, "cancelled-request", "cancelled-operation")
	assertAdmission(t, readMessage(t, disconnectingConnection, disconnectingReader), "cancelled-request", "cancelled-operation", "queued")

	sendOperation(t, remainingConnection, "remaining-request", "remaining-operation")
	assertAdmission(t, readMessage(t, remainingConnection, remainingReader), "remaining-request", "remaining-operation", "queued")

	assertControllerSnapshotEventually(t, controller, 1, 2, 1)

	if err := disconnectingConnection.Close(); err != nil {
		t.Fatalf("disconnect first owner: %v", err)
	}
	assertExecutorEvent(t, executor.cancelled, "running-operation")

	assertControllerSnapshotEventually(t, controller, 1, 1, 1)

	executor.release("running-operation")
	assertExecutorEvent(t, executor.started, "remaining-operation")
	assertControllerSnapshotEventually(t, controller, 1, 0, 1)

	executor.release("remaining-operation")
	result := readMessage(t, remainingConnection, remainingReader)
	if result.Type != stream.TypeResult || result.RequestID != "remaining-request" || result.State != "completed" {
		t.Fatalf("remaining owner result = %+v; want completed remaining-request", result)
	}
	assertControllerSnapshotEventually(t, controller, 0, 0, 0)
}

func TestServerHalfCloseCancelsOwner(t *testing.T) {
	executor := newControlledExecutor()
	_, controller, _, address, cleanup := startTestServer(t, domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  1,
	}, executor)
	defer cleanup()

	connection, reader := connectTestClient(t, address)
	sendOperation(t, connection, "half-close-request", "half-close-operation")
	assertAdmission(t, readMessage(t, connection, reader), "half-close-request", "half-close-operation", "started")
	awaitExecutorStart(t, executor, "half-close-operation")

	tcpConnection, ok := connection.(*net.TCPConn)
	if !ok {
		t.Fatalf("connection type = %T; want *net.TCPConn", connection)
	}
	if err := tcpConnection.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite() = %v; want nil", err)
	}

	assertControllerSnapshotEventually(t, controller, 0, 0, 0)
}

type rejectionEngine struct{}

func (rejectionEngine) Submit(_ string, _ domain.Operation) (admission.Decision, <-chan continuous.Result, error) {
	return admission.Rejected, nil, nil
}

func (rejectionEngine) CancelOwner(_ string) error {
	return nil
}

func TestServerConnectionLimitRejectsExcessAndRecovers(t *testing.T) {
	server, err := New(Config{
		MaxConnections:  1,
		MaxMessageBytes: 4096,
		OutgoingQueue:   2,
		ReadTimeout:     0,
		WriteTimeout:    time.Second,
	}, rejectionEngine{})
	if err != nil {
		t.Fatalf("create server: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	serverContext, cancelServer := context.WithCancel(context.Background())
	serverFinished := make(chan error, 1)
	go func() {
		serverFinished <- server.Serve(serverContext, listener)
	}()
	defer func() {
		cancelServer()
		_ = listener.Close()
		select {
		case serverError := <-serverFinished:
			if serverError != nil {
				t.Errorf("server shutdown: %v", serverError)
			}
		case <-time.After(2 * time.Second):
			t.Error("server did not stop")
		}
	}()

	firstConnection, firstReader := connectTestClient(t, listener.Addr().String())
	sendOperation(t, firstConnection, "first-request", "first-operation")
	assertAdmission(t, readMessage(t, firstConnection, firstReader), "first-request", "first-operation", "rejected")

	excessConnection, excessReader := connectTestClient(t, listener.Addr().String())
	if err := excessConnection.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := excessReader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("excess connection read error = %v; want EOF", err)
	}

	if err := firstConnection.Close(); err != nil {
		t.Fatalf("close admitted connection: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		candidate, dialError := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
		if dialError != nil {
			t.Fatalf("connect after releasing capacity: %v", dialError)
		}

		message := stream.Message{
			Type:      stream.TypeSubmit,
			RequestID: "recovery-request",
			Operation: &stream.Operation{
				ID:       "recovery-operation",
				ClientID: "test-client",
				Type:     "sleep",
				Cost:     1,
			},
		}
		writeError := stream.Encode(candidate, message)
		if writeError == nil {
			_ = candidate.SetReadDeadline(time.Now().Add(40 * time.Millisecond))
			line, readError := bufio.NewReader(candidate).ReadBytes('\n')
			if readError == nil {
				response, decodeError := stream.Decode(line)
				_ = candidate.Close()
				if decodeError != nil {
					t.Fatalf("decode recovery response: %v", decodeError)
				}
				assertAdmission(t, response, "recovery-request", "recovery-operation", "rejected")
				return
			}
		}
		_ = candidate.Close()
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("server did not admit new connections after capacity was released")
}

func TestServerSlowReaderDoesNotBlockConnectionHandler(t *testing.T) {
	server, err := New(Config{
		MaxConnections:  1,
		MaxMessageBytes: 4096,
		OutgoingQueue:   1,
		ReadTimeout:     0,
		WriteTimeout:    50 * time.Millisecond,
	}, rejectionEngine{})
	if err != nil {
		t.Fatalf("create server: %v", err)
	}

	serverConnection, clientConnection := net.Pipe()
	defer clientConnection.Close()

	handlerFinished := make(chan struct{})
	go func() {
		defer close(handlerFinished)
		server.handle(context.Background(), serverConnection)
	}()

	request := stream.Message{
		Type:      stream.TypeSubmit,
		RequestID: "slow-reader-request",
		Operation: &stream.Operation{
			ID: "slow-reader-operation", ClientID: "slow-client", Type: "sleep", Cost: 1,
		},
	}
	if err := stream.Encode(clientConnection, request); err != nil {
		t.Fatalf("submit operation: %v", err)
	}

	select {
	case <-handlerFinished:
	case <-time.After(2 * time.Second):
		t.Fatal("slow client blocked its connection handler past the write timeout")
	}
}

func TestServerShutdownClosesConnectionsButKeepsActiveReservations(t *testing.T) {
	executor := newCancellationResistantExecutor()
	controller, err := admission.New(domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  1,
	})
	if err != nil {
		t.Fatal(err)
	}

	coordinator, err := continuous.New(controller, executor)
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.Start(); err != nil {
		t.Fatal(err)
	}

	server, err := New(Config{
		MaxConnections:  2,
		MaxMessageBytes: 4096,
		OutgoingQueue:   4,
		WriteTimeout:    time.Second,
	}, coordinator)
	if err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	serverContext, cancelServer := context.WithCancel(context.Background())
	serverFinished := make(chan error, 1)
	go func() {
		serverFinished <- server.Serve(serverContext, listener)
	}()

	connection, reader := connectTestClient(t, listener.Addr().String())
	sendOperation(t, connection, "shutdown-request", "shutdown-operation")
	assertAdmission(t, readMessage(t, connection, reader), "shutdown-request", "shutdown-operation", "started")
	assertExecutorEvent(t, executor.started, "shutdown-operation")

	cancelServer()

	select {
	case serveError := <-serverFinished:
		if serveError != nil {
			t.Fatalf("Server.Serve() = %v, want nil after shutdown", serveError)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("TCP server did not stop after context cancellation")
	}

	assertExecutorEvent(t, executor.cancelled, "shutdown-operation")
	assertControllerSnapshotEventually(t, controller, 1, 0, 1)

	closeContext, cancelClose := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelClose()
	if closeError := coordinator.Close(closeContext); !errors.Is(closeError, context.DeadlineExceeded) {
		t.Fatalf("Coordinator.Close() = %v, want context.DeadlineExceeded", closeError)
	}

	assertControllerSnapshotEventually(t, controller, 1, 0, 1)
	executor.release("shutdown-operation")

	finishContext, cancelFinish := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelFinish()
	if closeError := coordinator.Close(finishContext); closeError != nil {
		t.Fatalf("Coordinator.Close() after executor return = %v, want nil", closeError)
	}
	assertControllerSnapshotEventually(t, controller, 0, 0, 0)
}

type lifecycleTrackingEngine struct {
	mutex            sync.Mutex
	transientOwners  []string
	persistentOwners []string
}

func (engine *lifecycleTrackingEngine) Submit(ownerID string, operation domain.Operation) (admission.Decision, <-chan continuous.Result, error) {
	return admission.Rejected, nil, nil
}

func (engine *lifecycleTrackingEngine) CancelOwner(ownerID string) error {
	engine.mutex.Lock()
	defer engine.mutex.Unlock()
	engine.persistentOwners = append(engine.persistentOwners, ownerID)
	return nil
}

func (engine *lifecycleTrackingEngine) CancelTransientOwner(ownerID string) error {
	engine.mutex.Lock()
	defer engine.mutex.Unlock()
	engine.transientOwners = append(engine.transientOwners, ownerID)
	return nil
}

func TestServerUsesTransientCancellationForDisconnectedConnection(t *testing.T) {
	engine := &lifecycleTrackingEngine{}
	config := Config{MaxConnections: 2, MaxMessageBytes: 1024, OutgoingQueue: 2, WriteTimeout: time.Second}

	firstServer, firstError := New(config, engine)
	if firstError != nil {
		t.Fatal(firstError)
	}
	secondServer, secondError := New(config, engine)
	if secondError != nil {
		t.Fatal(secondError)
	}

	for _, currentServer := range []*Server{firstServer, secondServer} {
		serverSide, clientSide := net.Pipe()
		finished := make(chan struct{})
		go func() {
			currentServer.handle(context.Background(), serverSide)
			close(finished)
		}()
		if closeError := clientSide.Close(); closeError != nil {
			t.Fatal(closeError)
		}
		select {
		case <-finished:
		case <-time.After(time.Second):
			t.Fatal("connection handler did not finish after disconnection")
		}
	}

	engine.mutex.Lock()
	defer engine.mutex.Unlock()
	if actualCount := len(engine.transientOwners); actualCount != 2 {
		t.Fatalf("transient cancellations = %d, want 2", actualCount)
	}
	if actualCount := len(engine.persistentOwners); actualCount != 0 {
		t.Fatalf("persistent cancellations = %d, want 0", actualCount)
	}
	if engine.transientOwners[0] == engine.transientOwners[1] {
		t.Fatalf("two TCP servers assigned the same owner ID: %q", engine.transientOwners[0])
	}
}

type inflightLimitTestEngine struct {
	mutex     sync.Mutex
	results   map[string]chan continuous.Result
	submitted chan string
}

func newInflightLimitTestEngine() *inflightLimitTestEngine {
	return &inflightLimitTestEngine{
		results:   make(map[string]chan continuous.Result),
		submitted: make(chan string, 8),
	}
}

func (engine *inflightLimitTestEngine) Submit(ownerID string, operation domain.Operation) (admission.Decision, <-chan continuous.Result, error) {
	resultChannel := make(chan continuous.Result, 1)

	engine.mutex.Lock()
	engine.results[operation.ID] = resultChannel
	engine.mutex.Unlock()

	engine.submitted <- operation.ID
	return admission.Started, resultChannel, nil
}

func (engine *inflightLimitTestEngine) CancelOwner(string) error {
	return nil
}

func (engine *inflightLimitTestEngine) finish(operationID string) {
	engine.mutex.Lock()
	resultChannel := engine.results[operationID]
	engine.mutex.Unlock()

	resultChannel <- continuous.Result{
		OperationID: operationID,
		Decision:    admission.Started,
		State:       domain.StateCompleted,
	}
	close(resultChannel)
}

func startInflightLimitTestPeer(t *testing.T, maxInFlight int) (net.Conn, *bufio.Reader, *inflightLimitTestEngine) {
	t.Helper()

	engine := newInflightLimitTestEngine()
	server, err := New(Config{
		MaxConnections:  1,
		MaxInFlight:     maxInFlight,
		MaxMessageBytes: 4096,
		OutgoingQueue:   4,
		WriteTimeout:    time.Second,
	}, engine)
	if err != nil {
		t.Fatalf("New() error = %v, want nil", err)
	}

	serverConnection, clientConnection := net.Pipe()
	peerContext, cancelPeer := context.WithCancel(context.Background())
	peerDone := make(chan struct{})

	go func() {
		defer close(peerDone)
		server.handle(peerContext, serverConnection)
	}()

	t.Cleanup(func() {
		cancelPeer()
		_ = clientConnection.Close()
		_ = serverConnection.Close()

		select {
		case <-peerDone:
		case <-time.After(2 * time.Second):
			t.Error("peer handler did not finish after connection closure")
		}
	})

	return clientConnection, bufio.NewReader(clientConnection), engine
}

func sendInflightLimitTestOperation(connection net.Conn, requestID string, operationID string) error {
	return stream.Encode(connection, stream.Message{
		Type:      stream.TypeSubmit,
		RequestID: requestID,
		Operation: &stream.Operation{
			ID: operationID, ClientID: "test-client", Type: "sleep", Cost: 1,
		},
	})
}

func readInflightLimitTestResponse(t *testing.T, connection net.Conn, reader *bufio.Reader) stream.Message {
	t.Helper()

	if err := connection.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline() error = %v, want nil", err)
	}

	messageData, err := reader.ReadBytes('\n')
	if err != nil {
		t.Fatalf("ReadBytes() error = %v, want response", err)
	}

	response, err := stream.Decode(messageData)
	if err != nil {
		t.Fatalf("Decode(%q) error = %v, want nil", messageData, err)
	}
	return response
}

func TestServerMaxInFlightAppliesBackpressureUntilTerminalResponse(t *testing.T) {
	connection, reader, engine := startInflightLimitTestPeer(t, 1)

	if err := sendInflightLimitTestOperation(connection, "first-request", "first-operation"); err != nil {
		t.Fatalf("first request error = %v, want nil", err)
	}

	firstAdmission := readInflightLimitTestResponse(t, connection, reader)
	if firstAdmission.Type != stream.TypeAdmission || firstAdmission.RequestID != "first-request" {
		t.Fatalf("first response = %+v, want admission for first-request", firstAdmission)
	}

	select {
	case operationID := <-engine.submitted:
		if operationID != "first-operation" {
			t.Fatalf("first submitted operation = %q, want first-operation", operationID)
		}
	case <-time.After(time.Second):
		t.Fatal("first operation was not submitted")
	}

	secondSendDone := make(chan error, 1)
	go func() {
		secondSendDone <- sendInflightLimitTestOperation(connection, "second-request", "second-operation")
	}()

	select {
	case err := <-secondSendDone:
		t.Fatalf("second request finished sending before slot release: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	engine.finish("first-operation")

	firstResult := readInflightLimitTestResponse(t, connection, reader)
	if firstResult.Type != stream.TypeResult || firstResult.RequestID != "first-request" {
		t.Fatalf("first result = %+v, want terminal result for first-request", firstResult)
	}

	select {
	case err := <-secondSendDone:
		if err != nil {
			t.Fatalf("second request error = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("second request was not read after terminal response")
	}

	secondAdmission := readInflightLimitTestResponse(t, connection, reader)
	if secondAdmission.Type != stream.TypeAdmission || secondAdmission.RequestID != "second-request" {
		t.Fatalf("second response = %+v, want admission for second-request", secondAdmission)
	}

	select {
	case operationID := <-engine.submitted:
		if operationID != "second-operation" {
			t.Fatalf("second submitted operation = %q, want second-operation", operationID)
		}
	case <-time.After(time.Second):
		t.Fatal("second operation was not submitted")
	}

	engine.finish("second-operation")
	secondResult := readInflightLimitTestResponse(t, connection, reader)
	if secondResult.Type != stream.TypeResult || secondResult.RequestID != "second-request" {
		t.Fatalf("second result = %+v, want terminal result for second-request", secondResult)
	}
}

func TestServerMaxInFlightReleasesSlotAfterInvalidMessage(t *testing.T) {
	connection, reader, engine := startInflightLimitTestPeer(t, 1)

	if _, err := connection.Write([]byte("{invalid-json}\n")); err != nil {
		t.Fatalf("writing invalid request error = %v, want nil", err)
	}

	invalidResponse := readInflightLimitTestResponse(t, connection, reader)
	if invalidResponse.Type != stream.TypeError {
		t.Fatalf("invalid response type = %q, want %q", invalidResponse.Type, stream.TypeError)
	}

	if err := sendInflightLimitTestOperation(connection, "valid-request", "valid-operation"); err != nil {
		t.Fatalf("valid request error = %v, want nil", err)
	}

	admission := readInflightLimitTestResponse(t, connection, reader)
	if admission.Type != stream.TypeAdmission || admission.RequestID != "valid-request" {
		t.Fatalf("admission = %+v, want admission for valid-request", admission)
	}

	select {
	case operationID := <-engine.submitted:
		if operationID != "valid-operation" {
			t.Fatalf("submitted operation = %q, want valid-operation", operationID)
		}
	case <-time.After(time.Second):
		t.Fatal("valid operation was not submitted after invalid request")
	}

	engine.finish("valid-operation")
	terminal := readInflightLimitTestResponse(t, connection, reader)
	if terminal.Type != stream.TypeResult || terminal.RequestID != "valid-request" {
		t.Fatalf("terminal = %+v, want result for valid-request", terminal)
	}
}

func TestServerMaxInFlightConfigValidation(t *testing.T) {
	validConfig := Config{
		MaxConnections:  1,
		MaxMessageBytes: 1024,
		OutgoingQueue:   1,
		WriteTimeout:    time.Second,
	}

	if err := validConfig.Validate(); err != nil {
		t.Fatalf("Validate() with MaxInFlight=0 error = %v, want nil", err)
	}

	validConfig.MaxInFlight = -1
	if err := validConfig.Validate(); err != ErrInvalidConfig {
		t.Fatalf("Validate() with MaxInFlight=-1 error = %v, want %v", err, ErrInvalidConfig)
	}
}

func TestServerSlowReaderWithInFlightLimitReleasesConnection(t *testing.T) {
	trackingEngine := &lifecycleTrackingEngine{}
	server, newError := New(Config{
		MaxConnections:  1,
		MaxInFlight:     1,
		MaxMessageBytes: 4096,
		OutgoingQueue:   1,
		WriteTimeout:    40 * time.Millisecond,
	}, trackingEngine)
	if newError != nil {
		t.Fatalf("New() error = %v, want nil", newError)
	}

	serverConnection, clientConnection := net.Pipe()
	defer clientConnection.Close()
	handlerFinished := make(chan struct{})
	go func() {
		defer close(handlerFinished)
		server.handle(context.Background(), serverConnection)
	}()

	if err := sendInflightLimitTestOperation(clientConnection, "slow-request", "slow-operation"); err != nil {
		t.Fatalf("send operation error = %v, want nil", err)
	}

	select {
	case <-handlerFinished:
	case <-time.After(2 * time.Second):
		_ = clientConnection.Close()
		t.Fatal("connection handler did not finish after write timeout")
	}

	trackingEngine.mutex.Lock()
	cancellations := append([]string(nil), trackingEngine.transientOwners...)
	trackingEngine.mutex.Unlock()
	if len(cancellations) != 1 || cancellations[0] == "" {
		t.Fatalf("transient owner cancellations = %v, want exactly one nonempty ID", cancellations)
	}
}

func TestServerOverflowedOutgoingQueueClosesSlowConnection(t *testing.T) {
	trackingEngine := &lifecycleTrackingEngine{}
	server, newError := New(Config{
		MaxConnections:  1,
		MaxInFlight:     0,
		MaxMessageBytes: 1024,
		OutgoingQueue:   1,
		WriteTimeout:    2 * time.Second,
	}, trackingEngine)
	if newError != nil {
		t.Fatalf("New() error = %v, want nil", newError)
	}

	serverConnection, clientConnection := net.Pipe()
	defer clientConnection.Close()
	handlerFinished := make(chan struct{})
	go func() {
		defer close(handlerFinished)
		server.handle(context.Background(), serverConnection)
	}()

	writeFinished := make(chan struct{})
	go func() {
		defer close(writeFinished)
		for range 20 {
			if _, writeError := clientConnection.Write([]byte("{bad-json}\n")); writeError != nil {
				return
			}
		}
	}()

	select {
	case <-handlerFinished:
	case <-time.After(time.Second):
		_ = clientConnection.Close()
		t.Fatal("queue saturation did not terminate slow connection")
	}

	select {
	case <-writeFinished:
	case <-time.After(time.Second):
		t.Fatal("client writer remained blocked after saturation closed the connection")
	}

	trackingEngine.mutex.Lock()
	cancellations := append([]string(nil), trackingEngine.transientOwners...)
	trackingEngine.mutex.Unlock()
	if len(cancellations) != 1 || cancellations[0] == "" {
		t.Fatalf("transient cancellations = %v, want one nonempty owner ID", cancellations)
	}
}

func TestServerIdleTimeoutClosesConnectionWithoutRequests(t *testing.T) {
	trackingEngine := &lifecycleTrackingEngine{}
	server, err := New(Config{
		MaxConnections:  1,
		MaxMessageBytes: 4096,
		OutgoingQueue:   4,
		IdleTimeout:     50 * time.Millisecond,
		WriteTimeout:    time.Second,
	}, trackingEngine)
	if err != nil {
		t.Fatal(err)
	}

	serverConnection, clientConnection := net.Pipe()
	defer clientConnection.Close()
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		server.handle(context.Background(), serverConnection)
	}()

	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		_ = clientConnection.Close()
		t.Fatal("inactive connection was not closed")
	}

	trackingEngine.mutex.Lock()
	cancellations := append([]string(nil), trackingEngine.transientOwners...)
	trackingEngine.mutex.Unlock()
	if len(cancellations) != 1 || cancellations[0] == "" {
		t.Fatalf("transient owner cancellations = %v, want one", cancellations)
	}
}

func TestServerIdleTimeoutDoesNotInterruptOutstandingResult(t *testing.T) {
	executor := newControlledExecutor()
	controller, err := admission.New(domain.Limits{
		MaxConcurrent: 1, MaxCapacity: 1, MaxQueueSize: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := continuous.New(controller, executor)
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeContext, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := coordinator.Close(closeContext); err != nil {
			t.Errorf("Close() = %v, want nil", err)
		}
	})

	server, err := New(Config{
		MaxConnections: 1, MaxInFlight: 1, MaxMessageBytes: 4096,
		OutgoingQueue: 4, IdleTimeout: 60 * time.Millisecond, WriteTimeout: time.Second,
	}, coordinator)
	if err != nil {
		t.Fatal(err)
	}
	serverConnection, clientConnection := net.Pipe()
	defer clientConnection.Close()
	handlerFinished := make(chan struct{})
	go func() {
		defer close(handlerFinished)
		server.handle(context.Background(), serverConnection)
	}()

	if err := sendInflightLimitTestOperation(clientConnection, "pending-request", "pending-operation"); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(clientConnection)
	admission := readInflightLimitTestResponse(t, clientConnection, reader)
	if admission.Type != stream.TypeAdmission || admission.Decision != stream.DecisionStarted {
		t.Fatalf("admission = %+v, want started", admission)
	}
	awaitExecutorStart(t, executor, "pending-operation")

	time.Sleep(150 * time.Millisecond)
	select {
	case <-handlerFinished:
		t.Fatal("connection closed while an operation was still pending")
	default:
	}

	executor.finish("pending-operation")
	result := readInflightLimitTestResponse(t, clientConnection, reader)
	if result.Type != stream.TypeResult || result.State != string(domain.StateCompleted) {
		t.Fatalf("result = %+v, want completed", result)
	}

	select {
	case <-handlerFinished:
	case <-time.After(2 * time.Second):
		_ = clientConnection.Close()
		t.Fatal("idle timeout did not restart after terminal response")
	}
}

func TestServerIdleTimeoutRejectsNegativeConfiguration(t *testing.T) {
	config := Config{
		MaxConnections: 1, MaxMessageBytes: 4096, OutgoingQueue: 4,
		IdleTimeout: -time.Second, WriteTimeout: time.Second,
	}
	if err := config.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Validate() = %v, want ErrInvalidConfig", err)
	}
	config.IdleTimeout = 0
	if err := config.Validate(); err != nil {
		t.Fatalf("Validate() with disabled idle timeout = %v, want nil", err)
	}
}

func TestServerIntegratedSaturationKeepsOtherOwnersQueuedUntilCapacityIsReleased(t *testing.T) {
	executor := newCancellationResistantExecutor()
	controller, err := admission.New(domain.Limits{
		MaxConcurrent: 1, MaxCapacity: 1, MaxQueueSize: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := continuous.NewWithOwnerLimits(controller, executor, continuous.OwnerLimits{
		MaxActive: 1, MaxPending: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.Start(); err != nil {
		t.Fatal(err)
	}
	server, err := New(Config{
		MaxConnections: 2, MaxInFlight: 1, MaxMessageBytes: 4096,
		OutgoingQueue: 4, ReadTimeout: 0, IdleTimeout: 80 * time.Millisecond,
		WriteTimeout: time.Second,
	}, coordinator)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverContext, stopServer := context.WithCancel(context.Background())
	serverFinished := make(chan error, 1)
	go func() { serverFinished <- server.Serve(serverContext, listener) }()
	defer func() {
		stopServer()
		_ = listener.Close()
		select {
		case serveError := <-serverFinished:
			if serveError != nil {
				t.Errorf("Serve() = %v, want nil", serveError)
			}
		case <-time.After(2 * time.Second):
			t.Error("Serve() did not return after shutdown")
		}
		closeContext, cancelClose := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelClose()
		if closeError := coordinator.Close(closeContext); closeError != nil {
			t.Errorf("Coordinator.Close() = %v, want nil", closeError)
		}
	}()

	firstConnection, firstReader := connectTestClient(t, listener.Addr().String())
	sendOperation(t, firstConnection, "first-request", "first-operation")
	assertAdmission(t, readMessage(t, firstConnection, firstReader), "first-request", "first-operation", stream.DecisionStarted)
	assertExecutorEvent(t, executor.started, "first-operation")

	secondConnection, secondReader := connectTestClient(t, listener.Addr().String())
	sendOperation(t, secondConnection, "second-request", "second-operation")
	assertAdmission(t, readMessage(t, secondConnection, secondReader), "second-request", "second-operation", stream.DecisionQueued)

	excessConnection, excessReader := connectTestClient(t, listener.Addr().String())
	if err := excessConnection.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := excessReader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("excess connection read error = %v, want EOF", err)
	}
	_ = excessConnection.Close()

	sendOperation(t, secondConnection, "third-request", "third-operation")
	if err := secondConnection.SetReadDeadline(time.Now().Add(150 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := secondReader.ReadByte(); err == nil {
		t.Fatal("server responded to third request before second result")
	} else if networkError, ok := err.(net.Error); !ok || !networkError.Timeout() {
		t.Fatalf("waiting behind MaxInFlight returned %v, want timeout", err)
	}
	assertControllerSnapshotEventually(t, controller, 1, 1, 1)

	if err := firstConnection.Close(); err != nil {
		t.Fatal(err)
	}
	assertExecutorEvent(t, executor.cancelled, "first-operation")
	assertControllerSnapshotEventually(t, controller, 1, 1, 1)

	executor.release("first-operation")
	assertExecutorEvent(t, executor.started, "second-operation")
	assertControllerSnapshotEventually(t, controller, 1, 0, 1)

	executor.release("second-operation")
	secondResult := readMessage(t, secondConnection, secondReader)
	if secondResult.Type != stream.TypeResult || secondResult.RequestID != "second-request" || secondResult.State != string(domain.StateCompleted) {
		t.Fatalf("second terminal result = %+v, want completed second-request", secondResult)
	}
	assertAdmission(t, readMessage(t, secondConnection, secondReader), "third-request", "third-operation", stream.DecisionStarted)
	assertExecutorEvent(t, executor.started, "third-operation")
	executor.release("third-operation")
	thirdResult := readMessage(t, secondConnection, secondReader)
	if thirdResult.Type != stream.TypeResult || thirdResult.RequestID != "third-request" || thirdResult.State != string(domain.StateCompleted) {
		t.Fatalf("third terminal result = %+v, want completed third-request", thirdResult)
	}
	assertControllerSnapshotEventually(t, controller, 0, 0, 0)
}

func TestServerIntegratedSlowReaderDoesNotBlockHealthyConnection(t *testing.T) {
	executor := newCancellationResistantExecutor()
	controller, err := admission.New(domain.Limits{
		MaxConcurrent: 2, MaxCapacity: 2, MaxQueueSize: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := continuous.New(controller, executor)
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		closeContext, cancelClose := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelClose()
		if closeError := coordinator.Close(closeContext); closeError != nil {
			t.Errorf("Coordinator.Close() = %v, want nil", closeError)
		}
	}()

	server, err := New(Config{
		MaxConnections: 2, MaxInFlight: 1, MaxMessageBytes: 4096,
		OutgoingQueue: 1, IdleTimeout: 100 * time.Millisecond,
		WriteTimeout: 80 * time.Millisecond,
	}, coordinator)
	if err != nil {
		t.Fatal(err)
	}
	slowServer, slowClient := net.Pipe()
	defer slowClient.Close()
	slowFinished := make(chan struct{})
	go func() {
		defer close(slowFinished)
		server.handle(context.Background(), slowServer)
	}()
	if err := sendInflightLimitTestOperation(slowClient, "slow-request", "slow-operation"); err != nil {
		t.Fatal(err)
	}
	assertExecutorEvent(t, executor.started, "slow-operation")

	healthyServer, healthyClient := net.Pipe()
	defer healthyClient.Close()
	healthyFinished := make(chan struct{})
	go func() {
		defer close(healthyFinished)
		server.handle(context.Background(), healthyServer)
	}()
	healthyReader := bufio.NewReader(healthyClient)
	if err := sendInflightLimitTestOperation(healthyClient, "healthy-request", "healthy-operation"); err != nil {
		t.Fatal(err)
	}
	assertAdmission(t, readMessage(t, healthyClient, healthyReader), "healthy-request", "healthy-operation", stream.DecisionStarted)
	assertExecutorEvent(t, executor.started, "healthy-operation")

	select {
	case <-slowFinished:
	case <-time.After(2 * time.Second):
		_ = slowClient.Close()
		t.Fatal("slow reader handler did not close after WriteTimeout")
	}
	assertExecutorEvent(t, executor.cancelled, "slow-operation")
	assertControllerSnapshotEventually(t, controller, 2, 0, 2)

	executor.release("healthy-operation")
	healthyResult := readMessage(t, healthyClient, healthyReader)
	if healthyResult.Type != stream.TypeResult || healthyResult.RequestID != "healthy-request" || healthyResult.State != string(domain.StateCompleted) {
		t.Fatalf("healthy result = %+v, want completed healthy-request", healthyResult)
	}
	assertControllerSnapshotEventually(t, controller, 1, 0, 1)

	executor.release("slow-operation")
	assertControllerSnapshotEventually(t, controller, 0, 0, 0)
	_ = healthyClient.Close()
	select {
	case <-healthyFinished:
	case <-time.After(2 * time.Second):
		t.Fatal("healthy connection handler did not exit")
	}
}

func TestServerDisconnectAtInFlightLimitCancelsOwnerBeforeExecutionFinishes(t *testing.T) {
	executor := newCancellationResistantExecutor()
	controller, err := admission.New(domain.Limits{
		MaxConcurrent: 1, MaxCapacity: 1, MaxQueueSize: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := continuous.New(controller, executor)
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		closeContext, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if closeError := coordinator.Close(closeContext); closeError != nil {
			t.Errorf("Close() = %v, want nil", closeError)
		}
	}()

	server, err := New(Config{
		MaxConnections: 1, MaxInFlight: 1, MaxMessageBytes: 4096,
		OutgoingQueue: 2, IdleTimeout: 0, WriteTimeout: time.Second,
	}, coordinator)
	if err != nil {
		t.Fatal(err)
	}
	serverSide, clientSide := net.Pipe()
	handlerFinished := make(chan struct{})
	go func() {
		defer close(handlerFinished)
		server.handle(context.Background(), serverSide)
	}()

	if sendError := sendInflightLimitTestOperation(clientSide, "inflight-request", "inflight-operation"); sendError != nil {
		t.Fatal(sendError)
	}
	reader := bufio.NewReader(clientSide)
	admissionMessage := readInflightLimitTestResponse(t, clientSide, reader)
	if admissionMessage.Type != stream.TypeAdmission || admissionMessage.Decision != stream.DecisionStarted {
		t.Fatalf("admission = %+v, want started", admissionMessage)
	}
	assertExecutorEvent(t, executor.started, "inflight-operation")
	_ = clientSide.Close()

	cancelledBeforeRelease := false
	select {
	case operationID := <-executor.cancelled:
		cancelledBeforeRelease = operationID == "inflight-operation"
	case <-time.After(150 * time.Millisecond):
	}

	executor.release("inflight-operation")
	select {
	case <-handlerFinished:
	case <-time.After(2 * time.Second):
		t.Fatal("TCP handler did not finish after releasing operation")
	}
	if !cancelledBeforeRelease {
		t.Error("disconnect was not detected while MaxInFlight was full; cancellation arrived too late")
	}
}
