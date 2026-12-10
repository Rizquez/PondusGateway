package continuous

import (
	"context"
	"errors"
	"fmt"
	"pondus-gateway/internal/control/admission"
	"pondus-gateway/internal/domain"
	"pondus-gateway/internal/execution"
	"sync"
)

var (
	ErrRequired           = errors.New("controller and executor are required")
	ErrStarted            = errors.New("coordinator has already started")
	ErrNotStarted         = errors.New("coordinator has not started")
	ErrClosed             = errors.New("coordinator is closing")
	ErrOwnerID            = errors.New("owner ID cannot be empty")
	ErrOwnerClosed        = errors.New("owner no longer accepts operations")
	ErrOwnerPendingLimit  = errors.New("owner pending operation limit reached")
	ErrInvalidOwnerLimits = errors.New("owner limits cannot be negative")
)

type OwnerLimits struct {
	MaxActive  int
	MaxPending int
}

type Result struct {
	OperationID string
	OwnerID     string
	Decision    admission.Decision
	State       domain.State
	Err         error
}

type Coordinator struct {
	controller    *admission.Controller
	executor      execution.Executor
	ownerLimits   OwnerLimits
	mutex         sync.Mutex
	started       bool
	requests      chan submission
	cancellations chan ownerCancellation
	completed     chan completion
	stop          chan struct{}
	done          chan struct{}
	stopOnce      sync.Once
	closeErr      error
}

type submission struct {
	ownerID   string
	operation domain.Operation
	reply     chan submissionResponse
}

type ownerCancellation struct {
	ownerID   string
	transient bool
	reply     chan error
}

type submissionResponse struct {
	decision admission.Decision
	result   <-chan Result
	err      error
}

type completion struct {
	id  string
	err error
}

type operationEntry struct {
	operation domain.Operation
	ownerID   string
	decision  admission.Decision
	result    chan Result
	cancel    context.CancelFunc
	started   bool
}

type internalState struct {
	coordinator  *Coordinator
	owner        *admission.Session
	entries      map[string]*operationEntry
	closedOwners map[string]struct{}
	closing      bool
	stopCh       <-chan struct{}
	err          error
}

func (limits OwnerLimits) Validate() error {
	if limits.MaxPending < 0 || limits.MaxActive < 0 {
		return ErrInvalidOwnerLimits
	}
	return nil
}

func New(controller *admission.Controller, executor execution.Executor) (*Coordinator, error) {
	return NewWithOwnerLimits(controller, executor, OwnerLimits{})
}

func NewWithOwnerLimits(controller *admission.Controller, executor execution.Executor, limits OwnerLimits) (*Coordinator, error) {
	if err := limits.Validate(); err != nil {
		return nil, err
	}

	if controller == nil || executor == nil {
		return nil, ErrRequired
	}

	return &Coordinator{
		controller:    controller,
		executor:      executor,
		ownerLimits:   limits,
		requests:      make(chan submission),
		cancellations: make(chan ownerCancellation),
		completed:     make(chan completion),
		stop:          make(chan struct{}),
		done:          make(chan struct{}),
	}, nil
}

func (coordinator *Coordinator) Start() error {
	coordinator.mutex.Lock()
	defer coordinator.mutex.Unlock()
	if coordinator.started {
		return ErrStarted
	}

	owner, err := coordinator.controller.Acquire()
	if err != nil {
		return err
	}

	coordinator.started = true
	go coordinator.run(owner)
	return nil
}

func (coordinator *Coordinator) Submit(ownerID string, operation domain.Operation) (admission.Decision, <-chan Result, error) {
	if ownerID == "" {
		return admission.Rejected, nil, ErrOwnerID
	}

	coordinator.mutex.Lock()
	started := coordinator.started
	coordinator.mutex.Unlock()
	if !started {
		return admission.Rejected, nil, ErrNotStarted
	}

	reply := make(chan submissionResponse, 1)
	select {
	case <-coordinator.stop:
		return admission.Rejected, nil, ErrClosed
	case <-coordinator.done:
		return admission.Rejected, nil, ErrClosed
	case coordinator.requests <- submission{ownerID: ownerID, operation: operation, reply: reply}:
	}

	outcome := <-reply
	return outcome.decision, outcome.result, outcome.err
}

func (coordinator *Coordinator) CancelOwner(ownerID string) error {
	return coordinator.cancelOwner(ownerID, false)
}

func (coordinator *Coordinator) CancelTransientOwner(ownerID string) error {
	return coordinator.cancelOwner(ownerID, true)
}

func (coordinator *Coordinator) cancelOwner(ownerID string, transient bool) error {
	if ownerID == "" {
		return ErrOwnerID
	}

	coordinator.mutex.Lock()
	started := coordinator.started
	coordinator.mutex.Unlock()
	if !started {
		return ErrNotStarted
	}

	reply := make(chan error, 1)
	select {
	case <-coordinator.stop:
		return ErrClosed
	case <-coordinator.done:
		return ErrClosed
	case coordinator.cancellations <- ownerCancellation{
		ownerID:   ownerID,
		transient: transient,
		reply:     reply,
	}:
	}

	return <-reply
}

func (coordinator *Coordinator) Close(ctx context.Context) error {
	coordinator.mutex.Lock()
	started := coordinator.started
	coordinator.mutex.Unlock()
	if !started {
		return ErrNotStarted
	}

	coordinator.stopOnce.Do(func() { close(coordinator.stop) })
	select {
	case <-coordinator.done:
		return coordinator.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (coodinator *Coordinator) run(owner *admission.Session) {
	state := &internalState{
		coordinator:  coodinator,
		owner:        owner,
		entries:      make(map[string]*operationEntry),
		closedOwners: make(map[string]struct{}),
		stopCh:       coodinator.stop,
	}

	defer func() {
		coodinator.closeErr = errors.Join(state.err, owner.Release())
		close(coodinator.done)
	}()

	for {
		if state.closing && len(state.entries) == 0 {
			return
		}

		select {
		case <-state.stopCh:
			state.abort(context.Canceled)
		case request := <-coodinator.requests:
			state.submit(request)
		case cancellation := <-coodinator.cancellations:
			state.cancelOwner(cancellation)
		case done := <-coodinator.completed:
			state.complete(done)
		}
	}
}

func (state *internalState) publish(entry *operationEntry, status domain.State, err error) {
	entry.result <- Result{
		OperationID: entry.operation.ID,
		OwnerID:     entry.ownerID,
		Decision:    entry.decision,
		State:       status,
		Err:         err,
	}
	close(entry.result)
	delete(state.entries, entry.operation.ID)
}

func (state *internalState) launch(entry *operationEntry) {
	entry.started = true
	ctx, cancel := context.WithCancel(context.Background())
	entry.cancel = cancel
	go func(op domain.Operation) {
		var err error
		defer func() {
			if value := recover(); value != nil {
				err = fmt.Errorf("executor panic: %v", value)
			}
			state.coordinator.completed <- completion{id: op.ID, err: err}
		}()
		err = state.coordinator.executor.Execute(ctx, op)
	}(entry.operation)
}

func (state *internalState) observeStop() {
	select {
	case <-state.coordinator.stop:
		state.abort(context.Canceled)
	default:
	}
}

func (state *internalState) abort(reason error) {
	if state.closing {
		return
	}

	state.closing = true
	state.stopCh = nil
	pending, err := state.owner.CancelPending()
	state.err = errors.Join(state.err, err)

	for _, operation := range pending {
		if entry := state.entries[operation.ID]; entry != nil {
			state.publish(entry, domain.StateCancelled, reason)
		}
	}

	for _, entry := range state.entries {
		if entry.cancel != nil {
			entry.cancel()
		}
	}
}

func (state *internalState) cancelOwner(request ownerCancellation) {
	select {
	case <-state.coordinator.stop:
		state.abort(context.Canceled)
	default:
	}

	if state.closing {
		request.reply <- ErrClosed
		return
	}

	if _, exists := state.closedOwners[request.ownerID]; exists {
		request.reply <- nil
		return
	}

	if !request.transient {
		state.closedOwners[request.ownerID] = struct{}{}
	}

	var cancelErr error
	for _, current := range state.entries {
		if current.ownerID != request.ownerID {
			continue
		}

		if current.started {
			current.cancel()
			continue
		}

		_, err := state.owner.CancelPendingByID(current.operation.ID)
		if err != nil {
			cancelErr = errors.Join(cancelErr, err)
			continue
		}

		state.publish(current, domain.StateCancelled, context.Canceled)
	}
	request.reply <- cancelErr
}

func (state *internalState) pendingCount(ownerID string) int {
	count := 0
	for _, entry := range state.entries {
		if entry.ownerID == ownerID && !entry.started {
			count++
		}
	}
	return count
}

func (state *internalState) activeCount(ownerID string) int {
	count := 0
	for _, entry := range state.entries {
		if entry.ownerID == ownerID && entry.started {
			count++
		}
	}
	return count
}

func (state *internalState) mayPromote(operation domain.Operation, active []domain.Operation) bool {
	limit := state.coordinator.ownerLimits.MaxActive
	if limit == 0 {
		return true
	}

	entry := state.entries[operation.ID]
	if entry == nil {
		return false
	}

	count := 0
	for _, running := range active {
		if current := state.entries[running.ID]; current != nil && current.ownerID == entry.ownerID {
			count++
		}
	}
	return count < limit
}

func (state *internalState) submit(request submission) {
	select {
	case <-state.coordinator.stop:
		state.abort(context.Canceled)
	default:
	}

	if state.closing {
		request.reply <- submissionResponse{decision: admission.Rejected, err: ErrClosed}
		return
	}

	if _, closed := state.closedOwners[request.ownerID]; closed {
		request.reply <- submissionResponse{decision: admission.Rejected, err: ErrOwnerClosed}
		return
	}

	var decision admission.Decision
	var err error
	if limit := state.coordinator.ownerLimits.MaxActive; limit > 0 && state.activeCount(request.ownerID) >= limit {
		decision, err = state.owner.SubmitPending(request.operation)
	} else {
		decision, err = state.owner.Submit(request.operation)
	}

	if err != nil || decision == admission.Rejected {
		request.reply <- submissionResponse{decision: decision, err: err}
		return
	}

	// The Controller is authoritative for whether this operation is queued
	// Roll back an excess pending admission before publishing it to the caller
	if decision == admission.Queued &&
		state.pendingCount(request.ownerID) >= state.coordinator.ownerLimits.MaxPending &&
		state.coordinator.ownerLimits.MaxPending > 0 {
		_, cancelErr := state.owner.CancelPendingByID(request.operation.ID)
		if cancelErr != nil {
			state.err = errors.Join(state.err, cancelErr)
			state.abort(cancelErr)
			request.reply <- submissionResponse{decision: admission.Rejected, err: cancelErr}
			return
		}
		request.reply <- submissionResponse{decision: admission.Rejected, err: ErrOwnerPendingLimit}
		return
	}

	entry := &operationEntry{
		operation: request.operation,
		ownerID:   request.ownerID,
		decision:  decision,
		result:    make(chan Result, 1),
	}

	state.entries[request.operation.ID] = entry
	if decision == admission.Started {
		state.launch(entry)
	}

	request.reply <- submissionResponse{
		decision: decision,
		result:   entry.result,
	}
}

func (state *internalState) complete(done completion) {
	entry := state.entries[done.id]
	if entry == nil {
		return
	}

	if entry.cancel != nil {
		entry.cancel()
	}

	state.observeStop()

	var promoted []domain.Operation
	var err error
	if state.closing {
		err = state.owner.FinishWithoutPromotion(done.id)
	} else {
		if state.coordinator.ownerLimits.MaxActive > 0 {
			promoted, err = state.owner.FinishEligible(done.id, state.mayPromote)
		} else {
			promoted, err = state.owner.Finish(done.id)
		}
	}

	status := domain.StateCompleted
	if errors.Is(done.err, context.Canceled) {
		status = domain.StateCancelled
	} else if done.err != nil {
		status = domain.StateFailed
	}

	state.publish(entry, status, done.err)

	if err != nil {
		state.err = errors.Join(state.err, err)
		for _, op := range promoted {
			if pending := state.entries[op.ID]; pending != nil {
				pending.started = true
				_ = state.owner.FinishWithoutPromotion(op.ID)
				state.publish(pending, domain.StateCancelled, err)
			}
		}

		state.abort(err)
		return
	}

	state.observeStop()

	if state.closing {
		for _, operation := range promoted {
			if next := state.entries[operation.ID]; next != nil {
				releaseErr := state.owner.FinishWithoutPromotion(operation.ID)
				state.err = errors.Join(state.err, releaseErr)
				state.publish(next, domain.StateCancelled, context.Canceled)
			}
		}

		return
	}

	for _, operation := range promoted {
		if next := state.entries[operation.ID]; next != nil {
			state.launch(next)
		}
	}
}
