package scheduler

import "pondus-gateway/internal/domain"

type Selector interface {
	Next(pending []domain.Operation, available uint64) int
}

type FIFO struct{}

func (FIFO) Next(pending []domain.Operation, available uint64) int {
	if len(pending) == 0 {
		return -1
	}

	if pending[0].Cost > available {
		return -1
	}

	return 0
}
