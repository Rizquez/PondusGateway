package budget

import (
	"errors"
	"sync"
)

var (
	ErrInvalidCost  = errors.New("cost must be greater than zero")
	ErrInvalidID    = errors.New("reservation ID cannot be empty")
	ErrDuplicate    = errors.New("reservation already exists")
	ErrInsufficient = errors.New("insufficient capacity")
	ErrNotFound     = errors.New("reservation not found")
	ErrCapacity     = errors.New("max capacity must be greater than zero")
)

type Capacity struct {
	mutex        sync.Mutex
	max          uint64
	used         uint64
	reservations map[string]uint64
}

func New(max uint64) (*Capacity, error) {
	if max == 0 {
		return nil, ErrCapacity
	}

	return &Capacity{
		max:          max,
		reservations: make(map[string]uint64),
	}, nil
}

func (capacity *Capacity) Reserve(id string, cost uint64) error {
	if id == "" {
		return ErrInvalidID
	}

	if cost == 0 {
		return ErrInvalidCost
	}

	capacity.mutex.Lock()
	defer capacity.mutex.Unlock()

	if _, exists := capacity.reservations[id]; exists {
		return ErrDuplicate
	}

	// Prevent uint64 overflow when checking the remaining capacity
	if cost > capacity.max-capacity.used {
		return ErrInsufficient
	}

	capacity.reservations[id] = cost
	capacity.used += cost

	return nil
}

func (capacity *Capacity) Release(id string) error {
	capacity.mutex.Lock()
	defer capacity.mutex.Unlock()

	cost, exists := capacity.reservations[id]
	if !exists {
		return ErrNotFound
	}

	delete(capacity.reservations, id)
	capacity.used -= cost

	return nil
}

func (capacity *Capacity) Snapshot() (used, available uint64) {
	capacity.mutex.Lock()
	defer capacity.mutex.Unlock()

	return capacity.used, capacity.max - capacity.used
}
