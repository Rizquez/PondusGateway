package admission

import (
	"errors"
	"fmt"
	"pondus-gateway/internal/control/budget"
	"pondus-gateway/internal/control/scheduler"
	"pondus-gateway/internal/domain"
	"sync"
)

var (
	ErrDuplicate          = errors.New("operation already admitted")
	ErrNotActive          = errors.New("operation is not active")
	ErrNotPending         = errors.New("operation is not pending")
	ErrControllerBusy     = errors.New("controller is owned by a session")
	ErrControllerNotEmpty = errors.New("controller has outstanding operations")
	ErrSchedulerEmpty     = errors.New("scheduler cannot be nil")
)

type Decision string

const (
	Started  Decision = "started"
	Queued   Decision = "queued"
	Rejected Decision = "rejected"
)

type Controller struct {
	mutex    sync.Mutex
	limits   domain.Limits
	capacity *budget.Capacity
	selector scheduler.Selector
	active   map[string]domain.Operation
	pending  []domain.Operation
	known    map[string]struct{}
	owner    *Session
}

type PromotionFilter func(operation domain.Operation, active []domain.Operation) bool

func New(limits domain.Limits) (*Controller, error) {
	return NewWithSelector(limits, scheduler.FIFO{})
}

func NewWithSelector(limits domain.Limits, selector scheduler.Selector) (*Controller, error) {
	if err := limits.Validate(); err != nil {
		return nil, err
	}

	if selector == nil {
		return nil, ErrSchedulerEmpty
	}

	max, err := budget.New(limits.MaxCapacity)
	if err != nil {
		return nil, err
	}

	return &Controller{
		limits:   limits,
		capacity: max,
		selector: selector,
		active:   make(map[string]domain.Operation),
		pending:  nil,
		known:    make(map[string]struct{}),
	}, nil
}

func NewWithStarvationGuard(limits domain.Limits, maxBypasses uint64) (*Controller, error) {
	starvation, err := scheduler.NewStarvationGuard(scheduler.CapacityFit{}, maxBypasses)
	if err != nil {
		return nil, err
	}

	return NewWithSelector(limits, starvation)
}

func (controller *Controller) Submit(operation domain.Operation) (Decision, error) {
	controller.mutex.Lock()
	defer controller.mutex.Unlock()
	if controller.owner != nil {
		return Rejected, ErrControllerBusy
	}
	return controller.submitLocked(operation)
}

func (controller *Controller) Finish(id string) ([]domain.Operation, error) {
	return controller.finish(id, true)
}

func (controller *Controller) FinishWithoutPromotion(id string) error {
	_, err := controller.finish(id, false)
	return err
}

func (controller *Controller) CancelPending() []domain.Operation {
	controller.mutex.Lock()
	defer controller.mutex.Unlock()
	if controller.owner != nil {
		return nil
	}
	return controller.cancelPendingLocked()
}

func (controller *Controller) Snapshot() (active int, queued int, used uint64) {
	controller.mutex.Lock()
	defer controller.mutex.Unlock()

	used, _ = controller.capacity.Snapshot()

	return len(controller.active), len(controller.pending), used
}

func (controller *Controller) Acquire() (*Session, error) {
	controller.mutex.Lock()
	defer controller.mutex.Unlock()

	if controller.owner != nil {
		return nil, ErrControllerBusy
	}

	used, _ := controller.capacity.Snapshot()
	if len(controller.active) != 0 || len(controller.pending) != 0 || used != 0 {
		return nil, ErrControllerNotEmpty
	}

	session := &Session{controller: controller}
	controller.owner = session

	return session, nil
}

func (controller *Controller) submitLocked(operation domain.Operation) (Decision, error) {
	return controller.submitWithModeLocked(operation, true)
}

func (controller *Controller) submitWithModeLocked(operation domain.Operation, mayStart bool) (Decision, error) {
	if err := operation.Validate(); err != nil {
		return Rejected, err
	}

	if _, exists := controller.known[operation.ID]; exists {
		return Rejected, ErrDuplicate
	}

	if operation.Cost > controller.limits.MaxCapacity {
		return Rejected, fmt.Errorf("operation cost exceeds maximum capacity")
	}

	_, available := controller.capacity.Snapshot()

	if mayStart && len(controller.pending) == 0 && len(controller.active) < controller.limits.MaxConcurrent && operation.Cost <= available {

		if err := controller.capacity.Reserve(operation.ID, operation.Cost); err != nil {
			return Rejected, err
		}

		controller.active[operation.ID] = operation
		controller.known[operation.ID] = struct{}{}

		return Started, nil
	}

	if len(controller.pending) >= controller.limits.MaxQueueSize {
		return Rejected, nil
	}

	controller.pending = append(controller.pending, operation)
	controller.known[operation.ID] = struct{}{}

	return Queued, nil
}

func (controller *Controller) finish(id string, promote bool) ([]domain.Operation, error) {
	controller.mutex.Lock()
	defer controller.mutex.Unlock()
	if controller.owner != nil {
		return nil, ErrControllerBusy
	}
	return controller.finishLocked(id, promote)
}

func (controller *Controller) finishLocked(id string, promote bool) ([]domain.Operation, error) {
	return controller.finishEligibleLocked(id, promote, nil)
}

func (controller *Controller) finishEligibleLocked(
	id string,
	promote bool,
	eligible PromotionFilter,
) ([]domain.Operation, error) {
	if _, exists := controller.active[id]; !exists {
		return nil, ErrNotActive
	}

	if err := controller.capacity.Release(id); err != nil {
		return nil, err
	}

	delete(controller.active, id)
	delete(controller.known, id)

	if !promote {
		return nil, nil
	}

	return controller.promotePendingEligible(eligible)
}

func (controller *Controller) promotePendingEligible(eligible PromotionFilter) ([]domain.Operation, error) {
	var promoted []domain.Operation

	for len(controller.pending) > 0 && len(controller.active) < controller.limits.MaxConcurrent {
		_, available := controller.capacity.Snapshot()
		candidates := controller.pending
		var positions []int

		if eligible != nil {
			active := make([]domain.Operation, 0, len(controller.active))
			for _, operation := range controller.active {
				active = append(active, operation)
			}

			candidates = make([]domain.Operation, 0, len(controller.pending))
			for index, operation := range controller.pending {
				if eligible(operation, active) {
					candidates = append(candidates, operation)
					positions = append(positions, index)
				}
			}
		}

		if len(candidates) == 0 {
			break
		}

		index := controller.selector.Next(candidates, available)

		if index == -1 {
			break
		}

		if index < 0 || index >= len(candidates) {
			return promoted, fmt.Errorf("scheduler returned invalid index: %d", index)
		}

		if eligible != nil {
			index = positions[index]
		}

		operation := controller.pending[index]
		if err := controller.capacity.Reserve(operation.ID, operation.Cost); err != nil {
			return promoted, err
		}

		controller.removePending(index)
		controller.active[operation.ID] = operation
		promoted = append(promoted, operation)
	}

	return promoted, nil
}

func (controller *Controller) removePending(index int) {
	copy(controller.pending[index:], controller.pending[index+1:])
	last := len(controller.pending) - 1
	controller.pending[last] = domain.Operation{}
	controller.pending = controller.pending[:last]
}

func (controller *Controller) cancelPendingLocked() []domain.Operation {
	cancelled := append(
		[]domain.Operation(nil),
		controller.pending...,
	)

	for _, operation := range cancelled {
		delete(controller.known, operation.ID)
	}

	for index := range controller.pending {
		controller.pending[index] = domain.Operation{}
	}

	controller.pending = nil

	return cancelled
}

func (controller *Controller) cancelPendingByIDLocked(id string) (domain.Operation, error) {
	for index, operation := range controller.pending {
		if operation.ID == id {
			controller.removePending(index)
			delete(controller.known, id)
			return operation, nil
		}
	}

	return domain.Operation{}, ErrNotPending
}
