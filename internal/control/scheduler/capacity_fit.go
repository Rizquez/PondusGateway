package scheduler

import "pondus-gateway/internal/domain"

type CapacityFit struct{}

func (CapacityFit) Next(pending []domain.Operation, available uint64) int {
	for index, operation := range pending {
		if operation.Cost <= available {
			return index
		}
	}

	return -1
}
