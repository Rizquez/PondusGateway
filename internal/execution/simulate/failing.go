package simulate

import (
	"context"
	"errors"
	"pondus-gateway/internal/domain"
)

var ErrMissingFailure = errors.New("failure error must not be nil")

type FailingExecutor struct {
	Err error
}

func (executor FailingExecutor) Execute(ctx context.Context, _ domain.Operation) error {
	if executor.Err == nil {
		return ErrMissingFailure
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	return executor.Err
}
