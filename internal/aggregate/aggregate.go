// Package aggregate builds attempt and child-task results. It performs no
// network calls; the dispatcher/runtime client supplies raw results first.
package aggregate

import (
	"context"
	"fmt"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// Aggregator is the pure result-combination contract from §4.5.
type Aggregator interface {
	Aggregate(ctx context.Context, t domain.Task, attempts []domain.Attempt, children []domain.Task) (domain.TaskResult, error)
}

type aggregator struct{}

var _ Aggregator = aggregator{}

// New returns an aggregator skeleton.
func New() Aggregator { return aggregator{} }

// >>> W-12 TODO: extract the final assistant message, usage, artifacts and
// child results; implement none/all_success policies and deterministic order.
func (aggregator) Aggregate(context.Context, domain.Task, []domain.Attempt, []domain.Task) (domain.TaskResult, error) {
	return domain.TaskResult{}, fmt.Errorf("aggregate.Aggregate: %w", domain.ErrNotImplemented)
}
