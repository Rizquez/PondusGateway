package domain

type State string

const (
	StatePending   State = "pending"
	StateRunning   State = "running"
	StateCompleted State = "completed"
	StateFailed    State = "failed"
	StateCancelled State = "cancelled"
)

func (state State) CanTransitionTo(next State) bool {
	switch state {
	case StatePending:
		return next == StateRunning || next == StateCancelled

	case StateRunning:
		return next == StateCompleted || next == StateFailed || next == StateCancelled

	default:
		return false
	}
}
