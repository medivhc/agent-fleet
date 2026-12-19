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

// VerifyResult reports the outcome of walking the full audit chain.
type VerifyResult = store.AuditVerifyResult

// Recorder appends and pages audit events and verifies the hash chain.
type Recorder interface {
	Append(ctx context.Context, e Event) error
	List(ctx context.Context, afterSeq int64, limit int) ([]Event, int64, error)
	Verify(ctx context.Context) (VerifyResult, error)
}

type recorder struct {
	store store.Store
	clock domain.Clock
}

var _ Recorder = (*recorder)(nil)

// New returns the SQLite-backed audit recorder.
func New(st store.Store, clk domain.Clock) Recorder {
	return &recorder{store: st, clock: clk}
}

// Append adds the next row in the hash chain. Seq/PrevHash/Hash on the input
// are ignored; the store assigns them inside its write transaction. Clock TS is
// used when the caller leaves TS zero, falling back to wall time if no clock
// was injected.
func (r *recorder) Append(ctx context.Context, e Event) error {
	if r == nil || r.store == nil {
		return fmt.Errorf("audit.Append: store is not configured")
	}
	if e.TS.IsZero() {
		if r.clock != nil {
			e.TS = r.clock.Now().UTC()
		} else {
			e.TS = time.Now().UTC()
		}
	}
	_, err := r.store.AppendAuditEvent(ctx, store.AuditEvent{
		TS:     e.TS,
		Actor:  e.Actor,
		Action: e.Action,
		TaskID: e.TaskID,
		NodeID: e.NodeID,
		Detail: e.Detail,
	})
	if err != nil {
		return fmt.Errorf("audit.Append: %w", err)
	}
	return nil
}

// List returns events after afterSeq in ascending sequence order.
func (r *recorder) List(ctx context.Context, afterSeq int64, limit int) ([]Event, int64, error) {
	if r == nil || r.store == nil {
		return nil, afterSeq, fmt.Errorf("audit.List: store is not configured")
	}
	rows, cursor, err := r.store.ListAuditEvents(ctx, afterSeq, limit)
	if err != nil {
		return nil, afterSeq, fmt.Errorf("audit.List: %w", err)
	}
	out := make([]Event, 0, len(rows))
	for _, row := range rows {
		out = append(out, fromStoreEvent(row))
	}
	return out, cursor, nil
}

// Verify walks the whole audit chain and returns the first broken sequence.
func (r *recorder) Verify(ctx context.Context) (VerifyResult, error) {
	if r == nil || r.store == nil {
		return VerifyResult{}, fmt.Errorf("audit.Verify: store is not configured")
	}
	res, err := r.store.VerifyAuditChain(ctx)
	if err != nil {
		return VerifyResult{}, fmt.Errorf("audit.Verify: %w", err)
	}
	return res, nil
}

func fromStoreEvent(row store.AuditEvent) Event {
	return Event{
		Seq:      row.Seq,
		TS:       row.TS,
		Actor:    row.Actor,
		Action:   row.Action,
		TaskID:   row.TaskID,
		NodeID:   row.NodeID,
		Detail:   row.Detail,
		PrevHash: row.PrevHash,
		Hash:     row.Hash,
	}
}
