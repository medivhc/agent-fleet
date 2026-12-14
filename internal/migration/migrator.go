// Package migration implements logical session handoff for W-13 and reserves
// the V2 physical-export interface. It may use runtime and store, never
// scheduler or api.
package migration

import (
	"context"
	"fmt"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/runtime"
	"github.com/medivhc/agent-fleet/internal/store"
)

// Plan is the concrete handoff decision for one task.
type Plan struct {
	Mode    domain.MigrationMode
	TaskID  domain.TaskID
	From    domain.NodeID
	To      domain.NodeID
	Session string
	Turn    string
	Summary string
}

// Result reports the outcome of executing a plan.
type Result struct {
	MigrationID    domain.MigrationID
	NewSessionID   string
	NewTurnID      string
	Mode           domain.MigrationMode
	WorkspaceMoved bool // always false in logical MVP migration
}

// Migrator plans and executes session migration.
type Migrator interface {
	Plan(ctx context.Context, t domain.Task, from, to domain.Node) (Plan, error)
	Execute(ctx context.Context, p Plan) (Result, error)
}

type migrator struct {
	store   store.Store
	runtime runtime.RuntimeFactory
}

var _ Migrator = (*migrator)(nil)

// New returns a migrator skeleton.
func New(st store.Store, rt runtime.RuntimeFactory) Migrator {
	return &migrator{store: st, runtime: rt}
}

// >>> W-13 TODO: logical handoff via a new session + summary turn, migration
// record/idempotency, failure fallback and awaiting_human escalation.
func (m *migrator) Plan(context.Context, domain.Task, domain.Node, domain.Node) (Plan, error) {
	return Plan{}, fmt.Errorf("migration.Plan: %w", domain.ErrNotImplemented)
}

func (m *migrator) Execute(context.Context, Plan) (Result, error) {
	return Result{}, fmt.Errorf("migration.Execute: %w", domain.ErrNotImplemented)
}
