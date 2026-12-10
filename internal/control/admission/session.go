package admission

import (
	"errors"
	"pondus-gateway/internal/domain"
)

var ErrSessionClosed = errors.New("controller session is not active")

type Session struct {
	controller *Controller
}

func (session *Session) Submit(operation domain.Operation) (Decision, error) {
	if session == nil || session.controller == nil {
		return Rejected, ErrSessionClosed
	}

	controller := session.controller
	controller.mutex.Lock()
	defer controller.mutex.Unlock()

	if !session.validLocked() {
		return Rejected, ErrSessionClosed
	}
	return controller.submitLocked(operation)
}

func (session *Session) SubmitPending(operation domain.Operation) (Decision, error) {
	if session == nil || session.controller == nil {
		return Rejected, ErrSessionClosed
	}

	controller := session.controller
	controller.mutex.Lock()
	defer controller.mutex.Unlock()

	if !session.validLocked() {
		return Rejected, ErrSessionClosed
	}

	return controller.submitWithModeLocked(operation, false)
}

func (session *Session) FinishEligible(id string, eligible PromotionFilter) ([]domain.Operation, error) {
	if session == nil || session.controller == nil {
		return nil, ErrSessionClosed
	}

	controller := session.controller
	controller.mutex.Lock()
	defer controller.mutex.Unlock()

	if !session.validLocked() {
		return nil, ErrSessionClosed
	}

	return controller.finishEligibleLocked(id, true, eligible)
}

func (session *Session) Finish(id string) ([]domain.Operation, error) {
	return session.finish(id, true)
}

func (session *Session) FinishWithoutPromotion(id string) error {
	_, err := session.finish(id, false)
	return err
}

func (session *Session) CancelPending() ([]domain.Operation, error) {
	if session == nil || session.controller == nil {
		return nil, ErrSessionClosed
	}

	controller := session.controller
	controller.mutex.Lock()
	defer controller.mutex.Unlock()

	if !session.validLocked() {
		return nil, ErrSessionClosed
	}
	return controller.cancelPendingLocked(), nil
}

func (session *Session) CancelPendingByID(id string) (domain.Operation, error) {
	if session == nil || session.controller == nil {
		return domain.Operation{}, ErrSessionClosed
	}

	controller := session.controller
	controller.mutex.Lock()
	defer controller.mutex.Unlock()

	if !session.validLocked() {
		return domain.Operation{}, ErrSessionClosed
	}

	return controller.cancelPendingByIDLocked(id)
}

func (session *Session) Snapshot() (active, queued int, used uint64) {
	if session == nil || session.controller == nil {
		return 0, 0, 0
	}
	return session.controller.Snapshot()
}

func (session *Session) Release() error {
	if session == nil || session.controller == nil {
		return ErrSessionClosed
	}

	controller := session.controller
	controller.mutex.Lock()
	defer controller.mutex.Unlock()

	if !session.validLocked() {
		return ErrSessionClosed
	}

	used, _ := controller.capacity.Snapshot()
	if len(controller.active) != 0 || len(controller.pending) != 0 || used != 0 {
		return ErrControllerNotEmpty
	}

	controller.owner = nil
	return nil
}

func (session *Session) finish(id string, promote bool) ([]domain.Operation, error) {
	if session == nil || session.controller == nil {
		return nil, ErrSessionClosed
	}

	controller := session.controller
	controller.mutex.Lock()
	defer controller.mutex.Unlock()

	if !session.validLocked() {
		return nil, ErrSessionClosed
	}

	return controller.finishLocked(id, promote)
}

func (session *Session) validLocked() bool {
	return session != nil && session.controller != nil && session.controller.owner == session
}
