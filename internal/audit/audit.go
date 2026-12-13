// Package audit records control-plane actions in an append-only hash chain.
// Task events are the user-facing stream; audit events are operator/security
// history and include node actions that have no task_id.
package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/store"
)

// Event is one audit row. Seq/PrevHash/Hash are assigned by the recorder.
type Event struct {
	Seq      int64
	TS       time.Time
	Actor    string
	Action   string
	TaskID   *domain.TaskID
	NodeID   *domain.NodeID
	Detail   json.RawMessage
	PrevHash string
	Hash     string
}

// Recorder appends and pages audit events.
type Recorder interface {
	Append(ctx context.Context, e Event) error
	List(ctx context.Context, afterSeq int64, limit int) ([]Event, int64, error)
}

type recorder struct {
	store store.Store
	clock domain.Clock
}

var _ Recorder = (*recorder)(nil)

// New returns an audit recorder skeleton.
func New(st store.Store, clk domain.Clock) Recorder {
	return &recorder{store: st, clock: clk}
}

// >>> W-10/W-12 TODO: append inside the store write transaction, compute
// SHA-256(prev_hash || canonical detail), expose List for operators.
func (r *recorder) Append(context.Context, Event) error {
	return fmt.Errorf("audit.Append: %w", domain.ErrNotImplemented)
}

func (r *recorder) List(context.Context, int64, int) ([]Event, int64, error) {
	return nil, 0, fmt.Errorf("audit.List: %w", domain.ErrNotImplemented)
}
