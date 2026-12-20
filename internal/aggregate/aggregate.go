// Package aggregate builds attempt and child-task results. It performs no
// network calls; the dispatcher/runtime client supplies raw results first.
package aggregate

import (
	"context"
	"fmt"
	"sort"
	"unicode/utf8"

	"github.com/medivhc/agent-fleet/internal/domain"
)

const (
	// resultSummaryLimit and childSummaryLimit come from §9.2/§9.5: keep the
	// final text readable but never let one result bloat the task row or SSE.
	resultSummaryLimit = 64 << 10
	childSummaryLimit  = 1 << 10
)

// Aggregator is the pure result-combination contract from §4.5.
type Aggregator interface {
	Aggregate(ctx context.Context, t domain.Task, attempts []domain.Attempt, children []domain.Task) (domain.TaskResult, error)
}

type aggregator struct{}

var _ Aggregator = aggregator{}

// New returns the aggregator.
func New() Aggregator { return aggregator{} }

// Aggregate implements §9.2/§9.3/§9.5: the winning attempt is the last
// succeeded attempt (or the last attempt when none succeeded), its final text
// is the summary, usage comes from that attempt only, and direct children are
// included as sorted, truncated summaries.
func (aggregator) Aggregate(_ context.Context, t domain.Task, attempts []domain.Attempt, children []domain.Task) (domain.TaskResult, error) {
	var last, lastSucceeded *domain.Attempt
	for i := range attempts {
		a := &attempts[i]
		if last == nil || a.Number >= last.Number {
			last = a
		}
		if a.State == domain.AttemptSucceeded && (lastSucceeded == nil || a.Number >= lastSucceeded.Number) {
			lastSucceeded = a
		}
	}
	winning := last
	if lastSucceeded != nil {
		winning = lastSucceeded
	}

	res := domain.TaskResult{
		Status:     domain.ResultFailed,
		FinishedAt: t.UpdatedAt,
	}
	if t.FinishedAt != nil {
		res.FinishedAt = *t.FinishedAt
	}
	if winning != nil {
		res.Attempt = winning.Number
		res.Usage = winning.Usage
		res.Runtime = &domain.RuntimeRef{
			NodeID:    winning.NodeID,
			SessionID: winning.RuntimeSessionID,
			TurnID:    winning.RuntimeTurnID,
		}
		if winning.FinishedAt != nil {
			res.FinishedAt = *winning.FinishedAt
		}
		if winning.Result != nil {
			var truncated bool
			res.Summary, truncated = truncate(winning.Result.Summary, resultSummaryLimit)
			res.Truncated = truncated || winning.Result.Truncated
			res.Output = winning.Result.Output
			res.Artifacts = winning.Result.Artifacts
			if winning.Result.Status != "" {
				res.Status = winning.Result.Status
			}
		}
		if winning.State == domain.AttemptSucceeded {
			res.Status = domain.ResultSucceeded
		}
	}

	res.Children = summarizeChildren(children)
	if t.State == domain.TaskCancelled {
		res.Status = domain.ResultCancelled
	}
	if res.Summary == "" {
		switch {
		case winning != nil && winning.Error != nil:
			res.Summary = winning.Error.Message
		case len(children) > 0:
			res.Summary = fmt.Sprintf("aggregated %d child task(s)", len(children))
		}
	}
	return res, nil
}

// EvaluateChildren applies the §9.5 parent policy. It returns an empty state
// while children are still running; callers then keep the parent aggregating.
func EvaluateChildren(policy string, children []domain.Task, quorum int) (domain.TaskState, *domain.TaskError) {
	if policy == "" || policy == "none" {
		return domain.TaskSucceeded, nil
	}
	if len(children) == 0 {
		return domain.TaskSucceeded, nil
	}

	allTerminal := true
	anySucceeded, anyFailed, anyAwaiting := false, false, false
	for _, c := range children {
		switch c.State {
		case domain.TaskSucceeded:
			anySucceeded = true
		case domain.TaskFailed, domain.TaskCancelled:
			anyFailed = true
		case domain.TaskAwaitingHuman:
			anyAwaiting = true
		default:
			allTerminal = false
		}
	}

	switch policy {
	case "all_success":
		if anyAwaiting {
			return domain.TaskAwaitingHuman, &domain.TaskError{
				Code: "child_awaiting_human", Message: "a child task is waiting for a human", Retryable: false,
			}
		}
		if anyFailed {
			return domain.TaskFailed, &domain.TaskError{
				Code: "child_failed", Message: "a child task failed", Retryable: false,
			}
		}
		if !allTerminal {
			return "", nil
		}
		return domain.TaskSucceeded, nil
	case "any_success":
		if anySucceeded {
			return domain.TaskSucceeded, nil
		}
		if !allTerminal {
			return "", nil
		}
		return domain.TaskFailed, &domain.TaskError{
			Code: "child_failed", Message: "no child task succeeded", Retryable: false,
		}
	case "quorum":
		if quorum <= 0 {
			quorum = len(children)/2 + 1
		}
		succeeded := 0
		for _, c := range children {
			if c.State == domain.TaskSucceeded {
				succeeded++
			}
		}
		if succeeded >= quorum {
			return domain.TaskSucceeded, nil
		}
		if !allTerminal {
			return "", nil
		}
		return domain.TaskFailed, &domain.TaskError{
			Code: "child_failed", Message: "child quorum was not met", Retryable: false,
		}
	default:
		return domain.TaskSucceeded, nil
	}
}

// SummarizeChildren exposes the §9.5 child summary projection (sorted by
// (created_at, task_id), summaries truncated) so read-only API views can reuse
// exactly the same shape as the aggregated task result.
func SummarizeChildren(children []domain.Task) []domain.ChildResult {
	return summarizeChildren(children)
}

func summarizeChildren(children []domain.Task) []domain.ChildResult {
	if len(children) == 0 {
		return nil
	}
	sorted := make([]domain.Task, len(children))
	copy(sorted, children)
	sort.SliceStable(sorted, func(i, j int) bool {
		if !sorted[i].CreatedAt.Equal(sorted[j].CreatedAt) {
			return sorted[i].CreatedAt.Before(sorted[j].CreatedAt)
		}
		return sorted[i].ID < sorted[j].ID
	})

	out := make([]domain.ChildResult, 0, len(sorted))
	for _, c := range sorted {
		child := domain.ChildResult{TaskID: c.ID, Status: c.State}
		if c.Result != nil {
			child.Summary, _ = truncate(c.Result.Summary, childSummaryLimit)
		}
		if c.LastError != nil {
			err := *c.LastError
			child.Error = &err
		}
		out = append(out, child)
	}
	return out
}

func truncate(s string, limit int) (string, bool) {
	if len(s) <= limit {
		return s, false
	}
	cut := s[:limit]
	for len(cut) > 0 && !utf8.ValidString(cut) {
		cut = cut[:len(cut)-1]
	}
	return cut, true
}
