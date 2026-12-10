package scheduler

import (
	"errors"
	"pondus-gateway/internal/domain"
	"sync"
)

var (
	ErrSelector    = errors.New("selector cannot be nil")
	ErrMaxBypasses = errors.New("max bypasses must be greater than zero")
)

type StarvationGuard struct {
	mutex       sync.Mutex
	selector    Selector
	maxBypasses uint64
	headID      string
	bypasses    uint64
}

func NewStarvationGuard(selector Selector, maxBypasses uint64) (*StarvationGuard, error) {
	if selector == nil {
		return nil, ErrSelector
	}

	if maxBypasses == 0 {
		return nil, ErrMaxBypasses
	}

	return &StarvationGuard{
		selector:    selector,
		maxBypasses: maxBypasses,
	}, nil
}

func (starvation *StarvationGuard) Next(pending []domain.Operation, available uint64) int {
	starvation.mutex.Lock()
	defer starvation.mutex.Unlock()

	if len(pending) == 0 {
		starvation.headID = ""
		starvation.bypasses = 0
		return -1
	}

	if starvation.headID != pending[0].ID {
		starvation.headID = pending[0].ID
		starvation.bypasses = 0
	}

	if pending[0].Cost <= available {
		starvation.bypasses = 0
		return 0
	}

	if starvation.bypasses >= starvation.maxBypasses {
		return -1
	}

	index := starvation.selector.Next(pending, available)

	if index > 0 && index < len(pending) {
		starvation.bypasses++
	}

	return index
}
