package continuous

import (
	"context"
	"errors"
	"fmt"
	"pondus-gateway/internal/control/admission"
	"pondus-gateway/internal/domain"
	"pondus-gateway/internal/execution"
	"strings"
	"sync"
	"testing"
	"time"
)

type blockingExecutor struct {
	started      chan string
	release      chan struct{}
	mutex        sync.Mutex
	calls        map[string]int
	ignoreCancel bool
}

func (executor *blockingExecutor) Execute(ctx context.Context, operation domain.Operation) error {
	executor.mutex.Lock()
	executor.calls[operation.ID]++
	executor.mutex.Unlock()

	executor.started <- operation.ID

	if executor.ignoreCancel {
		<-executor.release
		return ctx.Err()
	}

	select {
	case <-executor.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func newBlockingExecutor(bufferSize int, ignoreCancellation bool) *blockingExecutor {
	return &blockingExecutor{
		started:      make(chan string, bufferSize),
		release:      make(chan struct{}),
		calls:        make(map[string]int),
		ignoreCancel: ignoreCancellation,
	}
}

func newTestCoordinator(
	t *testing.T,
	limits domain.Limits,
	executor execution.Executor,
) (*Coordinator, *admission.Controller) {
	t.Helper()

	controller, err := admission.New(limits)
	if err != nil {
		t.Fatal(err)
	}

	coordinator, err := New(controller, executor)
	if err != nil {
		t.Fatal(err)
	}

	if err := coordinator.Start(); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		if err := coordinator.Close(ctx); err != nil {
			t.Errorf("Coordinator.Close() = %v", err)
		}
	})

	return coordinator, controller
}

func testOperation(operationID string, cost uint64) domain.Operation {
	return domain.Operation{
		ID:       operationID,
		ClientID: "client-test",
		Type:     "sleep",
		Cost:     cost,
	}
}

func assertCoordinatorSnapshot(
	t *testing.T,
	controller *admission.Controller,
	wantActive int,
	wantQueued int,
	wantUsed uint64,
) {
	t.Helper()

	active, queued, used := controller.Snapshot()
	if active != wantActive || queued != wantQueued || used != wantUsed {
		t.Fatalf(
			"Snapshot() = (active=%d, queued=%d, used=%d), want (%d, %d, %d)",
			active, queued, used, wantActive, wantQueued, wantUsed,
		)
	}
}

func assertOperationStarted(t *testing.T, started <-chan string, wantOperationID string) {
	t.Helper()

	select {
	case operationID := <-started:
		if operationID != wantOperationID {
			t.Fatalf("started operation = %q, want %q", operationID, wantOperationID)
		}
	case <-time.After(time.Second):
		t.Fatalf("operation %q did not start", wantOperationID)
	}
}

func awaitOperationResult(t *testing.T, results <-chan Result) Result {
	t.Helper()

	select {
	case result, open := <-results:
		if !open {
			t.Fatal("result channel closed without a result")
		}
		return result
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for an operation result")
	}

	return Result{}
}

func TestCoordinatorContinuousAdmissionAndPromotion(t *testing.T) {
	executor := newBlockingExecutor(8, false)
	coordinator, controller := newTestCoordinator(t, domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   2,
		MaxQueueSize:  2,
	}, executor)

	firstOperation := testOperation("first-operation", 2)
	secondOperation := testOperation("second-operation", 1)
	thirdOperation := testOperation("third-operation", 1)
	lastOperation := testOperation("rejected-operation", 1)

	firstDecision, firstResults, err := coordinator.Submit("owner-first", firstOperation)
	if err != nil || firstDecision != admission.Started {
		t.Fatalf("Submit(first) = (%s, %v), want Started", firstDecision, err)
	}
	assertOperationStarted(t, executor.started, firstOperation.ID)

	secondDecision, secondResults, err := coordinator.Submit("owner-second", secondOperation)
	if err != nil || secondDecision != admission.Queued {
		t.Fatalf("Submit(second) = (%s, %v), want Queued", secondDecision, err)
	}

	thirdDecision, thirdResults, err := coordinator.Submit("owner-first", thirdOperation)
	if err != nil || thirdDecision != admission.Queued {
		t.Fatalf("Submit(third) = (%s, %v), want Queued", thirdDecision, err)
	}

	rejectedDecision, rejectedResults, err := coordinator.Submit("owner-extra", lastOperation)
	if err != nil || rejectedDecision != admission.Rejected || rejectedResults != nil {
		t.Fatalf(
			"Submit(extra) = (%s, %v, %v), want Rejected and no result channel",
			rejectedDecision, rejectedResults, err,
		)
	}

	assertCoordinatorSnapshot(t, controller, 1, 2, 2)

	close(executor.release)

	firstResult := awaitOperationResult(t, firstResults)
	if firstResult.State != domain.StateCompleted || firstResult.OwnerID != "owner-first" {
		t.Fatalf("first result = %+v", firstResult)
	}

	assertOperationStarted(t, executor.started, secondOperation.ID)
	secondResult := awaitOperationResult(t, secondResults)
	if secondResult.State != domain.StateCompleted || secondResult.Decision != admission.Queued {
		t.Fatalf("second result = %+v", secondResult)
	}

	assertOperationStarted(t, executor.started, thirdOperation.ID)
	thirdResult := awaitOperationResult(t, thirdResults)
	if thirdResult.State != domain.StateCompleted {
		t.Fatalf("third result = %+v", thirdResult)
	}

	executor.mutex.Lock()
	defer executor.mutex.Unlock()

	for _, operationID := range []string{firstOperation.ID, secondOperation.ID, thirdOperation.ID} {
		if executor.calls[operationID] != 1 {
			t.Fatalf("Execute(%q) called %d times, want 1", operationID, executor.calls[operationID])
		}
	}
}

func TestCoordinatorCloseKeepsReservationUntilExecutionReturns(t *testing.T) {
	executor := newBlockingExecutor(2, true)
	coordinator, controller := newTestCoordinator(t, domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  2,
	}, executor)

	runningOperation := testOperation("running-operation", 1)
	pendingOperation := testOperation("pending-operation", 1)

	_, runningResults, err := coordinator.Submit("running-owner", runningOperation)
	if err != nil {
		t.Fatal(err)
	}
	assertOperationStarted(t, executor.started, runningOperation.ID)

	_, pendingResults, err := coordinator.Submit("pending-owner", pendingOperation)
	if err != nil {
		t.Fatal(err)
	}

	closeContext, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	if err := coordinator.Close(closeContext); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close() = %v, want context.DeadlineExceeded", err)
	}

	assertCoordinatorSnapshot(t, controller, 1, 0, 1)

	pendingResult := awaitOperationResult(t, pendingResults)
	if pendingResult.State != domain.StateCancelled {
		t.Fatalf("pending result = %+v, want Cancelled", pendingResult)
	}

	if _, _, err := coordinator.Submit("new-owner", testOperation("new-operation", 1)); !errors.Is(err, ErrClosed) {
		t.Fatalf("Submit() after Close() = %v, want ErrClosed", err)
	}

	close(executor.release)

	runningResult := awaitOperationResult(t, runningResults)
	if runningResult.State != domain.StateCancelled {
		t.Fatalf("running result = %+v, want Cancelled", runningResult)
	}

	if err := coordinator.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}

func TestCoordinatorConcurrentSubmitGlobalCapacity(t *testing.T) {
	const totalOperations = 10

	executor := newBlockingExecutor(32, false)
	coordinator, controller := newTestCoordinator(t, domain.Limits{
		MaxConcurrent: 2,
		MaxCapacity:   2,
		MaxQueueSize:  20,
	}, executor)

	var submissions sync.WaitGroup
	resultChannels := make(chan (<-chan Result), totalOperations)

	for operationIndex := range totalOperations {
		submissions.Add(1)

		go func(index int) {
			defer submissions.Done()

			operationID := fmt.Sprintf("operation-%d", index)
			ownerID := fmt.Sprintf("owner-%d", index)

			_, results, err := coordinator.Submit(ownerID, testOperation(operationID, 1))
			if err != nil {
				t.Errorf("Submit(%q) = %v", operationID, err)
				return
			}

			resultChannels <- results
		}(operationIndex)
	}

	submissions.Wait()
	assertCoordinatorSnapshot(t, controller, 2, 8, 2)

	close(executor.release)

	for range totalOperations {
		results := <-resultChannels
		result := awaitOperationResult(t, results)
		if result.State != domain.StateCompleted {
			t.Fatalf("operation result = %+v, want Completed", result)
		}
	}
}

func TestCoordinatorStartAndValidation(t *testing.T) {
	if _, err := New(nil, nil); !errors.Is(err, ErrRequired) {
		t.Fatalf("New(nil, nil) = %v, want ErrRequired", err)
	}

	executor := newBlockingExecutor(1, false)
	controller, err := admission.New(domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  1,
	})
	if err != nil {
		t.Fatal(err)
	}

	coordinator, err := New(controller, executor)
	if err != nil {
		t.Fatal(err)
	}

	if _, _, err := coordinator.Submit("owner", testOperation("operation", 1)); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("Submit() before Start() = %v, want ErrNotStarted", err)
	}

	if err := coordinator.Start(); err != nil {
		t.Fatal(err)
	}

	if err := coordinator.Start(); !errors.Is(err, ErrStarted) {
		t.Fatalf("Start() twice = %v, want ErrStarted", err)
	}

	if _, _, err := coordinator.Submit("", testOperation("operation", 1)); !errors.Is(err, ErrOwnerID) {
		t.Fatalf("Submit() without owner = %v, want ErrOwnerID", err)
	}

	if err := coordinator.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestCoordinatorUnreadResultAndIDReuse(t *testing.T) {
	executor := newBlockingExecutor(4, false)
	coordinator, _ := newTestCoordinator(t, domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  2,
	}, executor)

	operation := testOperation("reusable-operation", 1)

	_, firstResults, err := coordinator.Submit("first-owner", operation)
	if err != nil {
		t.Fatal(err)
	}

	assertOperationStarted(t, executor.started, operation.ID)
	close(executor.release)

	deadline := time.After(time.Second)
	var secondResults <-chan Result

	for {
		_, results, submitErr := coordinator.Submit("second-owner", operation)
		if submitErr == nil {
			secondResults = results
			break
		}

		if !errors.Is(submitErr, admission.ErrDuplicate) {
			t.Fatalf("Submit() for reused ID = %v, want ErrDuplicate until first completion", submitErr)
		}

		select {
		case <-deadline:
			t.Fatal("first execution did not release its operation ID")
		default:
			time.Sleep(time.Millisecond)
		}
	}

	assertOperationStarted(t, executor.started, operation.ID)

	secondResult := awaitOperationResult(t, secondResults)
	if secondResult.State != domain.StateCompleted || secondResult.OwnerID != "second-owner" {
		t.Fatalf("second result = %+v", secondResult)
	}

	firstResult := awaitOperationResult(t, firstResults)
	if firstResult.State != domain.StateCompleted || firstResult.OwnerID != "first-owner" {
		t.Fatalf("first result = %+v", firstResult)
	}
}

type panickingExecutor struct{}

func (panickingExecutor) Execute(context.Context, domain.Operation) error {
	panic("intentional")
}

func TestCoordinatorExecutorPanicBecomesOperationFailure(t *testing.T) {
	controller, err := admission.New(domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  0,
	})
	if err != nil {
		t.Fatal(err)
	}

	coordinator, err := New(controller, panickingExecutor{})
	if err != nil {
		t.Fatal(err)
	}

	if err := coordinator.Start(); err != nil {
		t.Fatal(err)
	}

	_, results, err := coordinator.Submit("owner", testOperation("panic-operation", 1))
	if err != nil {
		t.Fatal(err)
	}

	result := awaitOperationResult(t, results)
	if result.State != domain.StateFailed || result.Err == nil {
		t.Fatalf("panic result = %+v, want Failed with error", result)
	}

	if err := coordinator.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestCoordinatorCancelOwnerPreservesOtherPendingOperations(t *testing.T) {
	executor := newBlockingExecutor(4, true)
	coordinator, controller := newTestCoordinator(t, domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   2,
		MaxQueueSize:  3,
	}, executor)

	runningOperation := testOperation("owner-one-running", 2)
	otherOwnerOperation := testOperation("owner-two-pending", 1)
	cancelledOperation := testOperation("owner-one-pending", 1)

	runningDecision, runningResults, err := coordinator.Submit("owner-one", runningOperation)
	if err != nil || runningDecision != admission.Started {
		t.Fatalf("Submit(running) = (%s, %v), want (started, nil)", runningDecision, err)
	}
	assertOperationStarted(t, executor.started, runningOperation.ID)

	otherDecision, otherResults, err := coordinator.Submit("owner-two", otherOwnerOperation)
	if err != nil || otherDecision != admission.Queued {
		t.Fatalf("Submit(other owner) = (%s, %v), want (queued, nil)", otherDecision, err)
	}

	cancelledDecision, cancelledResults, err := coordinator.Submit("owner-one", cancelledOperation)
	if err != nil || cancelledDecision != admission.Queued {
		t.Fatalf("Submit(pending cancellation) = (%s, %v), want (queued, nil)", cancelledDecision, err)
	}

	if err := coordinator.CancelOwner("owner-one"); err != nil {
		t.Fatal(err)
	}

	cancelledResult := awaitOperationResult(t, cancelledResults)
	if cancelledResult.State != domain.StateCancelled || !errors.Is(cancelledResult.Err, context.Canceled) {
		t.Fatalf("cancelled pending result = %+v, want cancellation", cancelledResult)
	}

	assertCoordinatorSnapshot(t, controller, 1, 1, 2)

	select {
	case result := <-runningResults:
		t.Fatalf("active reservation released before executor returned: %+v", result)
	default:
	}

	if err := coordinator.CancelOwner("owner-one"); err != nil {
		t.Fatalf("repeated CancelOwner() = %v, want nil", err)
	}

	decision, results, err := coordinator.Submit("owner-one", testOperation("rejected-after-cancel", 1))
	if decision != admission.Rejected || results != nil || !errors.Is(err, ErrOwnerClosed) {
		t.Fatalf("Submit(closed owner) = (%s, %v, %v), want (rejected, nil, ErrOwnerClosed)", decision, results, err)
	}

	close(executor.release)

	runningResult := awaitOperationResult(t, runningResults)
	if runningResult.State != domain.StateCancelled {
		t.Fatalf("running result = %s, want cancelled", runningResult.State)
	}

	assertOperationStarted(t, executor.started, otherOwnerOperation.ID)
	otherResult := awaitOperationResult(t, otherResults)
	if otherResult.State != domain.StateCompleted {
		t.Fatalf("other owner result = %s, want completed", otherResult.State)
	}

	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}

func TestCoordinatorCancelOwnerDoesNotCancelOtherActiveExecutions(t *testing.T) {
	executor := newBlockingExecutor(4, false)
	coordinator, controller := newTestCoordinator(t, domain.Limits{
		MaxConcurrent: 2,
		MaxCapacity:   2,
		MaxQueueSize:  1,
	}, executor)

	cancelledOperation := testOperation("cancelled-active", 1)
	independentOperation := testOperation("independent-active", 1)

	cancelledDecision, cancelledResults, err := coordinator.Submit("disconnected-owner", cancelledOperation)
	if err != nil || cancelledDecision != admission.Started {
		t.Fatalf("Submit(cancelled) = (%s, %v), want started", cancelledDecision, err)
	}
	assertOperationStarted(t, executor.started, cancelledOperation.ID)

	independentDecision, independentResults, err := coordinator.Submit("connected-owner", independentOperation)
	if err != nil || independentDecision != admission.Started {
		t.Fatalf("Submit(independent) = (%s, %v), want started", independentDecision, err)
	}
	assertOperationStarted(t, executor.started, independentOperation.ID)

	if err := coordinator.CancelOwner("disconnected-owner"); err != nil {
		t.Fatal(err)
	}

	cancelledResult := awaitOperationResult(t, cancelledResults)
	if cancelledResult.State != domain.StateCancelled {
		t.Fatalf("cancelled owner state = %s, want cancelled", cancelledResult.State)
	}

	assertCoordinatorSnapshot(t, controller, 1, 0, 1)

	select {
	case result := <-independentResults:
		t.Fatalf("other owner was interrupted: %+v", result)
	default:
	}

	close(executor.release)

	independentResult := awaitOperationResult(t, independentResults)
	if independentResult.State != domain.StateCompleted {
		t.Fatalf("independent owner state = %s, want completed", independentResult.State)
	}

	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}

func TestCoordinatorCancelOwnerLifecycleValidation(t *testing.T) {
	executor := newBlockingExecutor(2, false)
	controller, err := admission.New(domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  1,
	})
	if err != nil {
		t.Fatal(err)
	}

	coordinator, err := New(controller, executor)
	if err != nil {
		t.Fatal(err)
	}

	if err := coordinator.CancelOwner("owner-before-start"); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("CancelOwner(before Start) = %v, want ErrNotStarted", err)
	}
	if err := coordinator.CancelOwner(""); !errors.Is(err, ErrOwnerID) {
		t.Fatalf("CancelOwner(empty owner) = %v, want ErrOwnerID", err)
	}
	if err := coordinator.Start(); err != nil {
		t.Fatal(err)
	}

	if err := coordinator.CancelOwner("owner-without-operations"); err != nil {
		t.Fatalf("CancelOwner(no operations) = %v, want nil", err)
	}

	decision, results, err := coordinator.Submit("owner-without-operations", testOperation("rejected-operation", 1))
	if decision != admission.Rejected || results != nil || !errors.Is(err, ErrOwnerClosed) {
		t.Fatalf("Submit(cancelled owner) = (%s, %v, %v), want ErrOwnerClosed", decision, results, err)
	}

	closeContext, cancelClose := context.WithTimeout(context.Background(), time.Second)
	defer cancelClose()
	if err := coordinator.Close(closeContext); err != nil {
		t.Fatal(err)
	}

	if err := coordinator.CancelOwner("owner-after-close"); !errors.Is(err, ErrClosed) {
		t.Fatalf("CancelOwner(after Close) = %v, want ErrClosed", err)
	}
}

type gatedPromotionSelector struct {
	entered chan struct{}
	proceed chan struct{}
	once    sync.Once
}

func (selector *gatedPromotionSelector) Next(pending []domain.Operation, available uint64) int {
	selector.once.Do(func() {
		close(selector.entered)
		<-selector.proceed
	})
	if len(pending) > 0 && pending[0].Cost <= available {
		return 0
	}
	return -1
}

func TestCoordinatorCloseDuringPromotionDoesNotLaunchPendingOperation(t *testing.T) {
	selector := &gatedPromotionSelector{
		entered: make(chan struct{}),
		proceed: make(chan struct{}),
	}

	controller, err := admission.NewWithSelector(domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  1,
	}, selector)

	if err != nil {
		t.Fatal(err)
	}

	executor := newBlockingExecutor(2, false)
	coordinator, err := New(controller, executor)
	if err != nil {
		t.Fatal(err)
	}

	if err := coordinator.Start(); err != nil {
		t.Fatal(err)
	}

	runningOperation := testOperation("running-before-close", 1)
	pendingOperation := testOperation("pending-at-close", 1)

	_, runningResults, err := coordinator.Submit("first-owner", runningOperation)
	if err != nil {
		t.Fatal(err)
	}
	assertOperationStarted(t, executor.started, runningOperation.ID)

	_, pendingResults, err := coordinator.Submit("second-owner", pendingOperation)
	if err != nil {
		t.Fatal(err)
	}

	close(executor.release)
	select {
	case <-selector.entered:
	case <-time.After(time.Second):
		t.Fatal("scheduler did not begin pending promotion")
	}

	closeContext, cancelClose := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancelClose()
	if err := coordinator.Close(closeContext); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close() during promotion = %v, want deadline exceeded", err)
	}

	close(selector.proceed)

	pendingResult := awaitOperationResult(t, pendingResults)
	if pendingResult.State != domain.StateCancelled {
		t.Fatalf("pending operation result = %+v, want cancelled", pendingResult)
	}
	if runningResult := awaitOperationResult(t, runningResults); runningResult.State != domain.StateCompleted {
		t.Fatalf("completed running operation = %+v, want completed", runningResult)
	}

	select {
	case startedOperationID := <-executor.started:
		t.Fatalf("operation %q launched after Close() request", startedOperationID)
	default:
	}
	if err := coordinator.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}

type invalidPromotionSelector struct{}

func (invalidPromotionSelector) Next(pending []domain.Operation, available uint64) int {
	return len(pending)
}

func TestCoordinatorSchedulerFailureCancelsPendingAndReleasesCapacity(t *testing.T) {
	controller, err := admission.NewWithSelector(domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  2,
	}, invalidPromotionSelector{})
	if err != nil {
		t.Fatal(err)
	}

	executor := newBlockingExecutor(2, false)
	coordinator, err := New(controller, executor)
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.Start(); err != nil {
		t.Fatal(err)
	}

	runningOperation := testOperation("running-before-scheduler-error", 1)
	pendingOperation := testOperation("pending-at-scheduler-error", 1)

	runningDecision, runningResults, err := coordinator.Submit("running-owner", runningOperation)
	if err != nil || runningDecision != admission.Started {
		t.Fatalf("Submit(running) = (%s, %v), want Started", runningDecision, err)
	}
	assertOperationStarted(t, executor.started, runningOperation.ID)

	pendingDecision, pendingResults, err := coordinator.Submit("pending-owner", pendingOperation)
	if err != nil || pendingDecision != admission.Queued {
		t.Fatalf("Submit(pending) = (%s, %v), want Queued", pendingDecision, err)
	}

	close(executor.release)

	runningResult := awaitOperationResult(t, runningResults)
	if runningResult.State != domain.StateCompleted {
		t.Fatalf("running result = %+v, want Completed", runningResult)
	}

	pendingResult := awaitOperationResult(t, pendingResults)
	if pendingResult.State != domain.StateCancelled || pendingResult.Err == nil {
		t.Fatalf("pending result = %+v, want Cancelled with scheduler error", pendingResult)
	}

	closeContext, cancelClose := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelClose()
	if err := coordinator.Close(closeContext); err == nil || !strings.Contains(err.Error(), "invalid index") {
		t.Fatalf("Close() = %v, want scheduler invalid-index error", err)
	}

	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}

func TestCoordinatorConcurrentCloseCallsPreserveSingleCleanup(t *testing.T) {
	executor := newBlockingExecutor(2, true)
	controller, err := admission.New(domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  1,
	})
	if err != nil {
		t.Fatal(err)
	}

	coordinator, err := New(controller, executor)
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.Start(); err != nil {
		t.Fatal(err)
	}

	operation := testOperation("operation-during-concurrent-close", 1)
	decision, results, err := coordinator.Submit("closing-owner", operation)
	if err != nil || decision != admission.Started {
		t.Fatalf("Submit() = (%s, %v), want Started", decision, err)
	}
	assertOperationStarted(t, executor.started, operation.ID)

	const closingCallers = 8
	var closeRequests sync.WaitGroup
	for range closingCallers {
		closeRequests.Add(1)
		go func() {
			defer closeRequests.Done()
			closeContext, cancelClose := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancelClose()
			if closeError := coordinator.Close(closeContext); !errors.Is(closeError, context.DeadlineExceeded) {
				t.Errorf("Close() = %v, want context.DeadlineExceeded", closeError)
			}
		}()
	}
	closeRequests.Wait()

	assertCoordinatorSnapshot(t, controller, 1, 0, 1)
	close(executor.release)

	result := awaitOperationResult(t, results)
	if result.State != domain.StateCancelled {
		t.Fatalf("result = %+v, want Cancelled", result)
	}

	if err := coordinator.Close(context.Background()); err != nil {
		t.Fatalf("final Close() = %v, want nil", err)
	}

	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}

type operationGateExecutor struct {
	started            chan string
	gates              map[string]chan struct{}
	ignoreCancellation bool
}

func (executor *operationGateExecutor) Execute(ctx context.Context, operation domain.Operation) error {
	executor.started <- operation.ID

	if executor.ignoreCancellation {
		<-executor.gates[operation.ID]
		return ctx.Err()
	}

	select {
	case <-executor.gates[operation.ID]:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func newCoordinatorWithPendingLimit(
	t *testing.T,
	controllerLimits domain.Limits,
	executor execution.Executor,
	maxPending int,
) (*Coordinator, *admission.Controller) {
	t.Helper()

	controller, err := admission.New(controllerLimits)
	if err != nil {
		t.Fatal(err)
	}

	coordinator, err := NewWithOwnerLimits(
		controller,
		executor,
		OwnerLimits{
			MaxPending: maxPending,
		},
	)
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
			t.Errorf("Coordinator.Close() = %v, want nil", err)
		}
	})

	return coordinator, controller
}

func TestCoordinatorOwnerPendingLimitAndRecovery(t *testing.T) {
	firstGate := make(chan struct{})
	secondGate := make(chan struct{})
	thirdGate := make(chan struct{})
	otherOwnerGate := make(chan struct{})

	executor := &operationGateExecutor{
		started: make(chan string, 4),
		gates: map[string]chan struct{}{
			"active-first":   firstGate,
			"pending-first":  secondGate,
			"excess-pending": thirdGate,
			"other-owner":    otherOwnerGate,
		},
	}

	coordinator, controller := newCoordinatorWithPendingLimit(t, domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  4,
	}, executor, 1)

	activeOperation := testOperation("active-first", 1)
	firstPendingOperation := testOperation("pending-first", 1)
	excessOperation := testOperation("excess-pending", 1)
	otherOwnerOperation := testOperation("other-owner", 1)
	secondPendingOperation := excessOperation

	activeDecision, activeResults, err := coordinator.Submit("owner-primary", activeOperation)
	if err != nil || activeDecision != admission.Started {
		t.Fatalf("Submit(active) = (%s, %v), want (started, nil)", activeDecision, err)
	}
	assertOperationStarted(t, executor.started, activeOperation.ID)

	firstDecision, firstResults, err := coordinator.Submit("owner-primary", firstPendingOperation)
	if err != nil || firstDecision != admission.Queued {
		t.Fatalf("Submit(first pending) = (%s, %v), want (queued, nil)", firstDecision, err)
	}

	rejectedDecision, rejectedResults, err := coordinator.Submit("owner-primary", excessOperation)
	if !errors.Is(err, ErrOwnerPendingLimit) || rejectedDecision != admission.Rejected || rejectedResults != nil {
		t.Fatalf("Submit(excess) = (%s, %v, %v), want (rejected, nil, ErrOwnerPendingLimit)", rejectedDecision, rejectedResults, err)
	}

	otherDecision, otherResults, err := coordinator.Submit("owner-secondary", otherOwnerOperation)
	if err != nil || otherDecision != admission.Queued {
		t.Fatalf("Submit(other owner) = (%s, %v), want (queued, nil)", otherDecision, err)
	}

	assertCoordinatorSnapshot(t, controller, 1, 2, 1)

	close(firstGate)
	if result := awaitOperationResult(t, activeResults); result.State != domain.StateCompleted {
		t.Fatalf("active result state = %s, want completed", result.State)
	}
	assertOperationStarted(t, executor.started, firstPendingOperation.ID)

	// Promotion releases the pending quota and the previously rejected ID can be reused.
	secondDecision, secondResults, err := coordinator.Submit("owner-primary", secondPendingOperation)
	if err != nil || secondDecision != admission.Queued {
		t.Fatalf("Submit(after promotion) = (%s, %v), want (queued, nil)", secondDecision, err)
	}
	assertCoordinatorSnapshot(t, controller, 1, 2, 1)

	close(secondGate)
	if result := awaitOperationResult(t, firstResults); result.State != domain.StateCompleted {
		t.Fatalf("first pending result state = %s, want completed", result.State)
	}
	assertOperationStarted(t, executor.started, otherOwnerOperation.ID)

	close(otherOwnerGate)
	if result := awaitOperationResult(t, otherResults); result.State != domain.StateCompleted {
		t.Fatalf("other owner result state = %s, want completed", result.State)
	}
	assertOperationStarted(t, executor.started, secondPendingOperation.ID)

	close(thirdGate)
	if result := awaitOperationResult(t, secondResults); result.State != domain.StateCompleted {
		t.Fatalf("second pending result state = %s, want completed", result.State)
	}
	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}

func TestCoordinatorPendingQuotaReleasedByOwnerCancellation(t *testing.T) {
	activeGate := make(chan struct{})
	otherOwnerGate := make(chan struct{})

	executor := &operationGateExecutor{
		started:            make(chan string, 2),
		ignoreCancellation: true,
		gates: map[string]chan struct{}{
			"active-owner-a":  activeGate,
			"pending-owner-b": otherOwnerGate,
		},
	}

	coordinator, controller := newCoordinatorWithPendingLimit(t, domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  3,
	}, executor, 1)

	activeOperation := testOperation("active-owner-a", 1)
	cancelledOperation := testOperation("pending-owner-a", 1)
	otherOwnerOperation := testOperation("pending-owner-b", 1)

	_, activeResults, err := coordinator.Submit("owner-a", activeOperation)
	if err != nil {
		t.Fatal(err)
	}
	assertOperationStarted(t, executor.started, activeOperation.ID)

	_, cancelledResults, err := coordinator.Submit("owner-a", cancelledOperation)
	if err != nil {
		t.Fatal(err)
	}

	_, otherOwnerResults, err := coordinator.Submit("owner-b", otherOwnerOperation)
	if err != nil {
		t.Fatal(err)
	}

	if err := coordinator.CancelOwner("owner-a"); err != nil {
		t.Fatalf("CancelOwner(owner-a) = %v, want nil", err)
	}

	cancelledResult := awaitOperationResult(t, cancelledResults)
	if cancelledResult.State != domain.StateCancelled {
		t.Fatalf("cancelled operation state = %s, want cancelled", cancelledResult.State)
	}

	assertCoordinatorSnapshot(t, controller, 1, 1, 1)

	close(activeGate)
	activeResult := awaitOperationResult(t, activeResults)
	if activeResult.State != domain.StateCancelled {
		t.Fatalf("active operation state = %s, want cancelled", activeResult.State)
	}

	assertOperationStarted(t, executor.started, otherOwnerOperation.ID)
	close(otherOwnerGate)
	otherResult := awaitOperationResult(t, otherOwnerResults)
	if otherResult.State != domain.StateCompleted {
		t.Fatalf("other owner operation state = %s, want completed", otherResult.State)
	}

	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}

func TestCoordinatorOwnerLimitsValidationAndDefaultCompatibility(t *testing.T) {
	controller, err := admission.New(domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  3,
	})
	if err != nil {
		t.Fatal(err)
	}

	executor := newBlockingExecutor(4, false)
	if _, err := NewWithOwnerLimits(controller, executor, OwnerLimits{MaxPending: -1}); !errors.Is(err, ErrInvalidOwnerLimits) {
		t.Fatalf("NewWithOwnerLimits(negative limit) = %v, want ErrInvalidOwnerLimits", err)
	}

	coordinator, err := New(controller, executor)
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
			t.Errorf("Coordinator.Close() = %v, want nil", err)
		}
	})

	activeOperation := testOperation("default-active", 1)
	firstPendingOperation := testOperation("default-pending-one", 1)
	secondPendingOperation := testOperation("default-pending-two", 1)

	activeDecision, activeResults, err := coordinator.Submit("same-owner", activeOperation)
	if err != nil || activeDecision != admission.Started {
		t.Fatalf("Submit(active) = (%s, %v), want (started, nil)", activeDecision, err)
	}
	assertOperationStarted(t, executor.started, activeOperation.ID)

	firstDecision, firstResults, err := coordinator.Submit("same-owner", firstPendingOperation)
	if err != nil || firstDecision != admission.Queued {
		t.Fatalf("Submit(first pending) = (%s, %v), want (queued, nil)", firstDecision, err)
	}

	secondDecision, secondResults, err := coordinator.Submit("same-owner", secondPendingOperation)
	if err != nil || secondDecision != admission.Queued {
		t.Fatalf("Submit(second pending) = (%s, %v), want (queued, nil)", secondDecision, err)
	}

	assertCoordinatorSnapshot(t, controller, 1, 2, 1)
	close(executor.release)

	for _, resultChannel := range []<-chan Result{activeResults, firstResults, secondResults} {
		result := awaitOperationResult(t, resultChannel)
		if result.State != domain.StateCompleted {
			t.Fatalf("operation %q state = %s, want completed", result.OperationID, result.State)
		}
	}
	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}

type gatedOwnerExecutor struct {
	started chan string
	mutex   sync.Mutex
	release map[string]chan struct{}
}

func newGatedOwnerExecutor(operationIDs ...string) *gatedOwnerExecutor {
	executor := &gatedOwnerExecutor{
		started: make(chan string, len(operationIDs)),
		release: make(map[string]chan struct{}, len(operationIDs)),
	}

	for _, operationID := range operationIDs {
		executor.release[operationID] = make(chan struct{})
	}

	return executor
}

func (executor *gatedOwnerExecutor) Execute(ctx context.Context, operation domain.Operation) error {
	executor.started <- operation.ID

	executor.mutex.Lock()
	release := executor.release[operation.ID]
	executor.mutex.Unlock()

	select {
	case <-release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (executor *gatedOwnerExecutor) releaseOperation(operationID string) {
	executor.mutex.Lock()
	defer executor.mutex.Unlock()

	close(executor.release[operationID])
}

func newCoordinatorWithOwnerLimits(
	t *testing.T,
	limits domain.Limits,
	ownerLimits OwnerLimits,
	executor execution.Executor,
) (*Coordinator, *admission.Controller) {
	t.Helper()

	controller, err := admission.New(limits)
	if err != nil {
		t.Fatal(err)
	}

	coordinator, err := NewWithOwnerLimits(controller, executor, ownerLimits)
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
			t.Errorf("Coordinator.Close() = %v, want nil", err)
		}
	})

	return coordinator, controller
}

func TestCoordinatorOwnerActiveLimitFiltersPromotions(t *testing.T) {
	executor := newGatedOwnerExecutor(
		"owner-a-running",
		"owner-a-pending",
		"owner-b-running",
		"owner-b-pending",
	)

	coordinator, controller := newCoordinatorWithOwnerLimits(
		t,
		domain.Limits{
			MaxConcurrent: 3,
			MaxCapacity:   3,
			MaxQueueSize:  4,
		},
		OwnerLimits{
			MaxActive:  1,
			MaxPending: 2,
		},
		executor,
	)

	type submittedOperation struct {
		ownerID      string
		operationID  string
		wantDecision admission.Decision
	}

	operations := []submittedOperation{
		{ownerID: "owner-a", operationID: "owner-a-running", wantDecision: admission.Started},
		{ownerID: "owner-b", operationID: "owner-b-running", wantDecision: admission.Started},
		{ownerID: "owner-a", operationID: "owner-a-pending", wantDecision: admission.Queued},
		{ownerID: "owner-b", operationID: "owner-b-pending", wantDecision: admission.Queued},
	}

	resultChannels := make(map[string]<-chan Result, len(operations))

	for _, submitted := range operations {
		decision, resultChannel, err := coordinator.Submit(
			submitted.ownerID,
			testOperation(submitted.operationID, 1),
		)

		if err != nil || decision != submitted.wantDecision {
			t.Fatalf(
				"Submit(%q) = (%s, %v), want (%s, nil)",
				submitted.operationID,
				decision,
				err,
				submitted.wantDecision,
			)
		}

		resultChannels[submitted.operationID] = resultChannel
	}

	startedOperations := make(map[string]bool, 2)

	for range 2 {
		select {
		case operationID := <-executor.started:
			startedOperations[operationID] = true
		case <-time.After(time.Second):
			t.Fatal("initial active operations did not start")
		}
	}

	if !startedOperations["owner-a-running"] || !startedOperations["owner-b-running"] {
		t.Fatalf(
			"started operations = %v, want owner-a-running and owner-b-running",
			startedOperations,
		)
	}

	assertCoordinatorSnapshot(t, controller, 2, 2, 2)

	executor.releaseOperation("owner-b-running")

	if result := awaitOperationResult(t, resultChannels["owner-b-running"]); result.State != domain.StateCompleted {
		t.Fatalf(
			"owner-b-running state = %s, want %s",
			result.State,
			domain.StateCompleted,
		)
	}

	assertOperationStarted(t, executor.started, "owner-b-pending")
	assertCoordinatorSnapshot(t, controller, 2, 1, 2)

	executor.releaseOperation("owner-b-pending")

	if result := awaitOperationResult(t, resultChannels["owner-b-pending"]); result.State != domain.StateCompleted {
		t.Fatalf(
			"owner-b-pending state = %s, want %s",
			result.State,
			domain.StateCompleted,
		)
	}

	assertCoordinatorSnapshot(t, controller, 1, 1, 1)

	executor.releaseOperation("owner-a-running")

	if result := awaitOperationResult(t, resultChannels["owner-a-running"]); result.State != domain.StateCompleted {
		t.Fatalf(
			"owner-a-running state = %s, want %s",
			result.State,
			domain.StateCompleted,
		)
	}

	assertOperationStarted(t, executor.started, "owner-a-pending")
	assertCoordinatorSnapshot(t, controller, 1, 0, 1)

	executor.releaseOperation("owner-a-pending")

	if result := awaitOperationResult(t, resultChannels["owner-a-pending"]); result.State != domain.StateCompleted {
		t.Fatalf(
			"owner-a-pending state = %s, want %s",
			result.State,
			domain.StateCompleted,
		)
	}

	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}

func TestCoordinatorOwnerActiveLimitRejectsWhenGlobalQueueIsFull(t *testing.T) {
	executor := newGatedOwnerExecutor("first-operation")

	coordinator, controller := newCoordinatorWithOwnerLimits(
		t,
		domain.Limits{
			MaxConcurrent: 2,
			MaxCapacity:   2,
			MaxQueueSize:  0,
		},
		OwnerLimits{MaxActive: 1},
		executor,
	)

	firstDecision, firstResults, err := coordinator.Submit(
		"owner-a",
		testOperation("first-operation", 1),
	)

	if err != nil || firstDecision != admission.Started {
		t.Fatalf(
			"first admission = (%s, %v), want (started, nil)",
			firstDecision,
			err,
		)
	}

	assertOperationStarted(t, executor.started, "first-operation")

	secondDecision, secondResults, err := coordinator.Submit(
		"owner-a",
		testOperation("second-operation", 1),
	)

	if err != nil || secondDecision != admission.Rejected || secondResults != nil {
		t.Fatalf(
			"second admission = (%s, %v, %v), want (rejected, nil, nil)",
			secondDecision,
			secondResults,
			err,
		)
	}

	assertCoordinatorSnapshot(t, controller, 1, 0, 1)

	executor.releaseOperation("first-operation")

	if result := awaitOperationResult(t, firstResults); result.State != domain.StateCompleted {
		t.Fatalf(
			"first operation state = %s, want %s",
			result.State,
			domain.StateCompleted,
		)
	}

	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}

func TestCoordinatorOwnerActiveLimitValidation(t *testing.T) {
	controller, err := admission.New(domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  1,
	})

	if err != nil {
		t.Fatal(err)
	}

	_, err = NewWithOwnerLimits(
		controller,
		newGatedOwnerExecutor(),
		OwnerLimits{MaxActive: -1},
	)

	if !errors.Is(err, ErrInvalidOwnerLimits) {
		t.Fatalf(
			"NewWithOwnerLimits(MaxActive=-1) error = %v, want %v",
			err,
			ErrInvalidOwnerLimits,
		)
	}
}

func TestCoordinatorOwnerActiveLimitAppliesWithinSamePromotionBatch(t *testing.T) {
	executor := newGatedOwnerExecutor(
		"a-running",
		"a-promoted",
		"a-deferred",
		"b-running",
		"b-promoted",
	)

	coordinator, controller := newCoordinatorWithOwnerLimits(
		t,
		domain.Limits{
			MaxConcurrent: 4,
			MaxCapacity:   5,
			MaxQueueSize:  4,
		},
		OwnerLimits{
			MaxActive:  2,
			MaxPending: 3,
		},
		executor,
	)

	type admissionCase struct {
		ownerID     string
		operationID string
		cost        uint64
		decision    admission.Decision
	}

	admissions := []admissionCase{
		{ownerID: "owner-a", operationID: "a-running", cost: 1, decision: admission.Started},
		{ownerID: "owner-b", operationID: "b-running", cost: 4, decision: admission.Started},
		{ownerID: "owner-a", operationID: "a-promoted", cost: 1, decision: admission.Queued},
		{ownerID: "owner-a", operationID: "a-deferred", cost: 1, decision: admission.Queued},
		{ownerID: "owner-b", operationID: "b-promoted", cost: 1, decision: admission.Queued},
	}

	results := make(map[string]<-chan Result, len(admissions))

	for _, current := range admissions {
		decision, resultChannel, err := coordinator.Submit(
			current.ownerID,
			testOperation(current.operationID, current.cost),
		)

		if err != nil || decision != current.decision {
			t.Fatalf(
				"Submit(%q) = (%s, %v), want (%s, nil)",
				current.operationID,
				decision,
				err,
				current.decision,
			)
		}

		results[current.operationID] = resultChannel
	}

	initiallyStarted := make(map[string]bool)

	for range 2 {
		select {
		case operationID := <-executor.started:
			initiallyStarted[operationID] = true
		case <-time.After(time.Second):
			t.Fatal("initial operations were not launched")
		}
	}

	if !initiallyStarted["a-running"] || !initiallyStarted["b-running"] {
		t.Fatalf(
			"started = %v, want a-running and b-running",
			initiallyStarted,
		)
	}

	assertCoordinatorSnapshot(t, controller, 2, 3, 5)

	executor.releaseOperation("b-running")

	if result := awaitOperationResult(t, results["b-running"]); result.State != domain.StateCompleted {
		t.Fatalf("b-running state = %s, want completed", result.State)
	}

	promoted := make(map[string]bool)

	for range 2 {
		select {
		case operationID := <-executor.started:
			promoted[operationID] = true
		case <-time.After(time.Second):
			t.Fatal("expected two eligible promotions")
		}
	}

	if !promoted["a-promoted"] || !promoted["b-promoted"] {
		t.Fatalf(
			"promoted = %v, want a-promoted and b-promoted",
			promoted,
		)
	}

	assertCoordinatorSnapshot(t, controller, 3, 1, 3)

	executor.releaseOperation("a-running")

	if result := awaitOperationResult(t, results["a-running"]); result.State != domain.StateCompleted {
		t.Fatalf("a-running state = %s, want completed", result.State)
	}

	assertOperationStarted(t, executor.started, "a-deferred")
	assertCoordinatorSnapshot(t, controller, 3, 0, 3)

	for _, operationID := range []string{
		"a-promoted",
		"a-deferred",
		"b-promoted",
	} {
		executor.releaseOperation(operationID)

		if result := awaitOperationResult(t, results[operationID]); result.State != domain.StateCompleted {
			t.Fatalf(
				"%s state = %s, want completed",
				operationID,
				result.State,
			)
		}
	}

	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}

type cancellationControlledExecutor struct {
	started            chan string
	release            map[string]chan struct{}
	ignoreCancellation map[string]bool
}

func newCancellationControlledExecutor(ignoredOperationIDs []string, operationIDs ...string) *cancellationControlledExecutor {
	executor := &cancellationControlledExecutor{
		started:            make(chan string, len(operationIDs)),
		release:            make(map[string]chan struct{}, len(operationIDs)),
		ignoreCancellation: make(map[string]bool, len(ignoredOperationIDs)),
	}

	for _, operationID := range operationIDs {
		executor.release[operationID] = make(chan struct{})
	}

	for _, operationID := range ignoredOperationIDs {
		executor.ignoreCancellation[operationID] = true
	}

	return executor
}

func (executor *cancellationControlledExecutor) Execute(executionContext context.Context, operation domain.Operation) error {
	executor.started <- operation.ID
	release := executor.release[operation.ID]

	if executor.ignoreCancellation[operation.ID] {
		<-executionContext.Done()
		<-release
		return executionContext.Err()
	}

	select {
	case <-release:
		return nil
	case <-executionContext.Done():
		return executionContext.Err()
	}
}

func (executor *cancellationControlledExecutor) releaseOperation(operationID string) {
	close(executor.release[operationID])
}

func TestCoordinatorOwnerCancellationRecoversPendingQuotaButRetainsActiveReservation(t *testing.T) {
	executor := newCancellationControlledExecutor(
		[]string{"owner-a-active"},
		"owner-a-active",
		"owner-b-active",
		"owner-b-queued",
		"owner-a-pending",
	)
	coordinator, controller := newCoordinatorWithOwnerLimits(
		t,
		domain.Limits{
			MaxConcurrent: 2,
			MaxCapacity:   2,
			MaxQueueSize:  3,
		},
		OwnerLimits{
			MaxActive:  1,
			MaxPending: 1,
		},
		executor,
	)

	type admissionCase struct {
		ownerID      string
		operationID  string
		wantDecision admission.Decision
	}

	admissions := []admissionCase{
		{ownerID: "owner-a", operationID: "owner-a-active", wantDecision: admission.Started},
		{ownerID: "owner-b", operationID: "owner-b-active", wantDecision: admission.Started},
		{ownerID: "owner-a", operationID: "owner-a-pending", wantDecision: admission.Queued},
		{ownerID: "owner-b", operationID: "owner-b-queued", wantDecision: admission.Queued},
	}

	results := make(map[string]<-chan Result, len(admissions))
	for _, requested := range admissions {
		decision, resultChannel, err := coordinator.Submit(requested.ownerID, testOperation(requested.operationID, 1))
		if err != nil || decision != requested.wantDecision {
			t.Fatalf(
				"Submit(%q) = (%s, %v), want (%s, nil)",
				requested.operationID, decision, err, requested.wantDecision,
			)
		}
		results[requested.operationID] = resultChannel
	}

	initiallyStarted := make(map[string]bool, 2)
	for range 2 {
		select {
		case operationID := <-executor.started:
			initiallyStarted[operationID] = true
		case <-time.After(time.Second):
			t.Fatal("initial active operations did not start")
		}
	}
	if !initiallyStarted["owner-a-active"] || !initiallyStarted["owner-b-active"] {
		t.Fatalf("started operations = %v, want owner-a-active and owner-b-active", initiallyStarted)
	}
	assertCoordinatorSnapshot(t, controller, 2, 2, 2)

	if err := coordinator.CancelOwner("owner-a"); err != nil {
		t.Fatalf("CancelOwner(owner-a) = %v, want nil", err)
	}

	cancelled := awaitOperationResult(t, results["owner-a-pending"])
	if cancelled.State != domain.StateCancelled || !errors.Is(cancelled.Err, context.Canceled) {
		t.Fatalf("owner-a-pending result = (%s, %v), want (cancelled, context.Canceled)", cancelled.State, cancelled.Err)
	}
	assertCoordinatorSnapshot(t, controller, 2, 1, 2)

	decision, resultChannel, err := coordinator.Submit("owner-a", testOperation("owner-a-new", 1))
	if decision != admission.Rejected || !errors.Is(err, ErrOwnerClosed) || resultChannel != nil {
		t.Fatalf("Submit(closed owner) = (%s, %v, %v), want (rejected, nil, ErrOwnerClosed)", decision, resultChannel, err)
	}

	executor.releaseOperation("owner-b-active")
	if result := awaitOperationResult(t, results["owner-b-active"]); result.State != domain.StateCompleted {
		t.Fatalf("owner-b-active state = %s, want completed", result.State)
	}
	assertOperationStarted(t, executor.started, "owner-b-queued")
	assertCoordinatorSnapshot(t, controller, 2, 0, 2)

	executor.releaseOperation("owner-b-queued")
	if result := awaitOperationResult(t, results["owner-b-queued"]); result.State != domain.StateCompleted {
		t.Fatalf("owner-b-queued state = %s, want completed", result.State)
	}
	assertCoordinatorSnapshot(t, controller, 1, 0, 1)

	executor.releaseOperation("owner-a-active")
	activeResult := awaitOperationResult(t, results["owner-a-active"])
	if activeResult.State != domain.StateCancelled || !errors.Is(activeResult.Err, context.Canceled) {
		t.Fatalf("owner-a-active result = (%s, %v), want (cancelled, context.Canceled)", activeResult.State, activeResult.Err)
	}
	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}

func TestCoordinatorCloseWithOwnerQuotasRetainsResourcesUntilExecutorReturns(t *testing.T) {
	executor := newCancellationControlledExecutor(
		[]string{"active-before-close"},
		"active-before-close", "pending-before-close",
	)
	coordinator, controller := newCoordinatorWithOwnerLimits(
		t,
		domain.Limits{MaxConcurrent: 1, MaxCapacity: 1, MaxQueueSize: 2},
		OwnerLimits{MaxActive: 1, MaxPending: 1},
		executor,
	)

	activeDecision, activeResults, err := coordinator.Submit("owner-a", testOperation("active-before-close", 1))
	if err != nil || activeDecision != admission.Started {
		t.Fatalf("Submit(active) = (%s, %v), want (started, nil)", activeDecision, err)
	}
	assertOperationStarted(t, executor.started, "active-before-close")

	pendingDecision, pendingResults, err := coordinator.Submit("owner-a", testOperation("pending-before-close", 1))
	if err != nil || pendingDecision != admission.Queued {
		t.Fatalf("Submit(pending) = (%s, %v), want (queued, nil)", pendingDecision, err)
	}

	closeContext, cancel := context.WithCancel(context.Background())
	cancel()
	if closeErr := coordinator.Close(closeContext); !errors.Is(closeErr, context.Canceled) {
		t.Fatalf("Close(cancelled context) = %v, want context.Canceled", closeErr)
	}

	pendingResult := awaitOperationResult(t, pendingResults)
	if pendingResult.State != domain.StateCancelled || !errors.Is(pendingResult.Err, context.Canceled) {
		t.Fatalf("pending result = (%s, %v), want (cancelled, context.Canceled)", pendingResult.State, pendingResult.Err)
	}
	assertCoordinatorSnapshot(t, controller, 1, 0, 1)

	executor.releaseOperation("active-before-close")
	activeResult := awaitOperationResult(t, activeResults)
	if activeResult.State != domain.StateCancelled || !errors.Is(activeResult.Err, context.Canceled) {
		t.Fatalf("active result = (%s, %v), want (cancelled, context.Canceled)", activeResult.State, activeResult.Err)
	}
	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}

func TestCoordinatorTransientOwnerCancellationDoesNotRetainTombstones(t *testing.T) {
	controller, controllerError := admission.New(domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  1,
	})
	if controllerError != nil {
		t.Fatal(controllerError)
	}

	session, acquireError := controller.Acquire()
	if acquireError != nil {
		t.Fatal(acquireError)
	}
	defer func() {
		if releaseError := session.Release(); releaseError != nil {
			t.Errorf("Session.Release() = %v, want nil", releaseError)
		}
	}()

	state := &internalState{
		owner:        session,
		entries:      make(map[string]*operationEntry),
		closedOwners: make(map[string]struct{}),
		coordinator:  &Coordinator{stop: make(chan struct{})},
	}

	for ownerIndex := 0; ownerIndex < 1000; ownerIndex++ {
		response := make(chan error, 1)
		state.cancelOwner(ownerCancellation{
			ownerID:   fmt.Sprintf("tcp-ephemeral-%d", ownerIndex),
			transient: true,
			reply:     response,
		})
		if cancelError := <-response; cancelError != nil {
			t.Fatalf("CancelTransientOwner(%d) = %v, want nil", ownerIndex, cancelError)
		}
	}

	if actualCount := len(state.closedOwners); actualCount != 0 {
		t.Fatalf("retained transient owners = %d, want 0", actualCount)
	}

	response := make(chan error, 1)
	state.cancelOwner(ownerCancellation{ownerID: "persistent-owner", reply: response})
	if cancelError := <-response; cancelError != nil {
		t.Fatalf("CancelOwner(persistent-owner) = %v, want nil", cancelError)
	}
	if actualCount := len(state.closedOwners); actualCount != 1 {
		t.Fatalf("retained permanent owners = %d, want 1", actualCount)
	}
}

func TestCoordinatorTransientOwnerLifecycleValidation(t *testing.T) {
	controller, controllerError := admission.New(domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  1,
	})
	if controllerError != nil {
		t.Fatal(controllerError)
	}
	coordinator, createError := New(controller, newBlockingExecutor(1, false))
	if createError != nil {
		t.Fatal(createError)
	}
	if cancelError := coordinator.CancelTransientOwner("owner-not-started"); !errors.Is(cancelError, ErrNotStarted) {
		t.Fatalf("CancelTransientOwner(before Start) = %v, want %v", cancelError, ErrNotStarted)
	}
	if startError := coordinator.Start(); startError != nil {
		t.Fatal(startError)
	}
	if cancelError := coordinator.CancelTransientOwner(""); !errors.Is(cancelError, ErrOwnerID) {
		t.Fatalf("CancelTransientOwner(empty) = %v, want %v", cancelError, ErrOwnerID)
	}
	if cancelError := coordinator.CancelTransientOwner("tcp-temporary"); cancelError != nil {
		t.Fatalf("CancelTransientOwner(tcp-temporary) = %v, want nil", cancelError)
	}
	if closeError := coordinator.Close(context.Background()); closeError != nil {
		t.Fatalf("Close() = %v, want nil", closeError)
	}
	if cancelError := coordinator.CancelTransientOwner("tcp-after-close"); !errors.Is(cancelError, ErrClosed) {
		t.Fatalf("CancelTransientOwner(after Close) = %v, want %v", cancelError, ErrClosed)
	}
}

func TestCoordinatorTransientOwnerCancellationKeepsReservationUntilExecutorReturns(t *testing.T) {
	executor := newBlockingExecutor(2, true)
	coordinator, controller := newTestCoordinator(t, domain.Limits{
		MaxConcurrent: 1,
		MaxCapacity:   1,
		MaxQueueSize:  1,
	}, executor)

	cancelledDecision, cancelledResults, submitError := coordinator.Submit(
		"tcp-disconnected-owner",
		testOperation("transient-active-operation", 1),
	)
	if submitError != nil || cancelledDecision != admission.Started {
		t.Fatalf("Submit(transient owner) = (%s, %v), want (started, nil)", cancelledDecision, submitError)
	}
	assertOperationStarted(t, executor.started, "transient-active-operation")

	if cancelError := coordinator.CancelTransientOwner("tcp-disconnected-owner"); cancelError != nil {
		t.Fatalf("CancelTransientOwner() = %v, want nil", cancelError)
	}
	assertCoordinatorSnapshot(t, controller, 1, 0, 1)

	otherDecision, otherResults, otherError := coordinator.Submit(
		"tcp-independent-owner",
		testOperation("independent-pending-operation", 1),
	)
	if otherError != nil || otherDecision != admission.Queued {
		t.Fatalf("Submit(other owner) = (%s, %v), want (queued, nil)", otherDecision, otherError)
	}
	assertCoordinatorSnapshot(t, controller, 1, 1, 1)

	close(executor.release)
	cancelledResult := awaitOperationResult(t, cancelledResults)
	if cancelledResult.State != domain.StateCancelled {
		t.Fatalf("transient result state = %s, want %s", cancelledResult.State, domain.StateCancelled)
	}
	assertOperationStarted(t, executor.started, "independent-pending-operation")

	otherResult := awaitOperationResult(t, otherResults)
	if otherResult.State != domain.StateCompleted {
		t.Fatalf("independent result state = %s, want %s", otherResult.State, domain.StateCompleted)
	}
	assertCoordinatorSnapshot(t, controller, 0, 0, 0)
}
