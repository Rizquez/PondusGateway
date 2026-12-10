package domain

import "fmt"

type Lifecycle struct {
	state State
}

func NewLifecycle() *Lifecycle {
	return &Lifecycle{state: StatePending}
}

func (lifecycle *Lifecycle) State() State {
	return lifecycle.state
}

func (lifecycle *Lifecycle) TransitionTo(state State) error {
	if !lifecycle.state.CanTransitionTo(state) {
		return fmt.Errorf("invalid operation state transition: %s -> %s", lifecycle.state, state)
	}

	lifecycle.state = state
	return nil
}
