package execution

import (
	"context"
	"pondus-gateway/internal/domain"
)

type Executor interface {
	Execute(ctx context.Context, operation domain.Operation) error
}
