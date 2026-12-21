// Package migration implements logical session handoff for W-13 and reserves
// the V2 physical-export interface. It may use runtime and store, never
// scheduler or api.
package migration

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/runtime"
	"github.com/medivhc/agent-fleet/internal/store"
)

const (
	// maxSummaryBytes is the §10.2 bound for the handoff bundle: recent messages
	// full text plus older role lines, never above 256 KiB.
	maxSummaryBytes = 256 << 10
	maxExtractMsgs  = 500
	messagePageSize = 200
)

var (
	// ErrMigrationDisabled is returned when task.metadata.migration=never.
	ErrMigrationDisabled = errors.New("migration: disabled for task")
	// ErrTargetUnhealthy is returned when the handoff target is not healthy.
	ErrTargetUnhealthy = errors.New("migration: target node is not healthy")
	// ErrCapabilityMismatch is returned when the target misses required caps.
	ErrCapabilityMismatch = errors.New("migration: target node misses required capabilities")
	// ErrVersionMismatch is returned when the target node version is below the
	// task's min_runtime_version floor (§7.2 #5).
	ErrVersionMismatch = errors.New("migration: target node version below task min_runtime_version")
	// ErrSameNode is returned when source and target are the same node.
	ErrSameNode = errors.New("migration: source and target node are identical")
	// ErrNoAttempt is returned when the task has no attempt to migrate from.
	ErrNoAttempt = errors.New("migration: task has no attempt")
)

// Options carries injected clock and ID generator. Zero values fall back to
// wall clock and a timestamp-based id so tests and callers stay explicit.
// Mode selects the default migration mode (logical unless physical is
// explicitly configured); a Plan can still be overridden per request.
type Options struct {
	Clock domain.Clock
	IDs   domain.IDGenerator
	Mode  domain.MigrationMode
}

// Plan is the concrete handoff decision for one task.
type Plan struct {
	Mode        domain.MigrationMode
	MigrationID domain.MigrationID
	TaskID      domain.TaskID
	AttemptID   domain.AttemptID
	AttemptNo   int
	From        domain.NodeID
	To          domain.NodeID
	Session     string
	Turn        string
	Summary     string
}

// Result reports the outcome of executing a plan.
type Result struct {
	MigrationID    domain.MigrationID
	NewAttemptID   domain.AttemptID
	NewAttemptNo   int
	NewSessionID   string
	NewTurnID      string
	Mode           domain.MigrationMode
	WorkspaceMoved bool // always false in logical MVP migration
	Reused         bool // true when an idempotent replay returned an existing handoff
}

// Migrator plans and executes session migration.
type Migrator interface {
	Plan(ctx context.Context, t domain.Task, from, to domain.Node) (Plan, error)
	Execute(ctx context.Context, p Plan) (Result, error)
}

type migrator struct {
	store   store.Store
	runtime runtime.RuntimeFactory
	clock   domain.Clock
	ids     domain.IDGenerator
	mode    domain.MigrationMode
}

var _ Migrator = (*migrator)(nil)

// New returns the migrator. It implements logical handoff and the §10.3
// physical path when the runtime supports session export/import.
func New(st store.Store, rt runtime.RuntimeFactory, opts ...Options) Migrator {
	m := &migrator{store: st, runtime: rt, clock: systemClock{}, mode: domain.MigrationLogical}
	if len(opts) > 0 {
		m.clock = opts[0].Clock
		m.ids = opts[0].IDs
		if opts[0].Mode == domain.MigrationPhysical {
			m.mode = domain.MigrationPhysical
		}
	}
	if m.clock == nil {
		m.clock = systemClock{}
	}
	if m.ids == nil {
		m.ids = fallbackIDs{}
	}
	return m
}

// Plan validates the source/target nodes and task, picks the latest attempt as
// the migration source, and returns a logical handoff plan. It performs no
// runtime calls and writes nothing; Execute owns durability.
func (m *migrator) Plan(ctx context.Context, t domain.Task, from, to domain.Node) (Plan, error) {
	if t.ID == "" {
		return Plan{}, fmt.Errorf("migration.Plan: task id is required")
	}
	if !canHandoffState(t.State) {
		return Plan{}, fmt.Errorf("migration.Plan %s: task state %s: %w", t.ID, t.State, domain.ErrInvalidTransition)
	}
	if strings.EqualFold(strings.TrimSpace(t.Metadata["migration"]), "never") {
		return Plan{}, fmt.Errorf("migration.Plan %s: %w", t.ID, ErrMigrationDisabled)
	}
	if from.ID == "" || to.ID == "" {
		return Plan{}, fmt.Errorf("migration.Plan %s: source and target nodes are required", t.ID)
	}
	if from.ID == to.ID {
		return Plan{}, fmt.Errorf("migration.Plan %s: %w", t.ID, ErrSameNode)
	}
	if to.Status != domain.NodeHealthy {
		return Plan{}, fmt.Errorf("migration.Plan %s: target %s is %s: %w", t.ID, to.ID, to.Status, ErrTargetUnhealthy)
	}
	if err := checkCapabilities(t, to); err != nil {
		return Plan{}, err
	}
	if err := checkRuntimeVersion(t, to); err != nil {
		return Plan{}, err
	}

	attempts, err := m.store.ListAttempts(ctx, t.ID)
	if err != nil {
		return Plan{}, err
	}
	if len(attempts) == 0 {
		return Plan{}, fmt.Errorf("migration.Plan %s: %w", t.ID, ErrNoAttempt)
	}
	old := attempts[len(attempts)-1]
	for _, a := range attempts {
		if a.Number > old.Number {
			old = a
		}
	}
	if domain.IsTerminalAttemptState(old.State) && old.State != domain.AttemptLost {
		return Plan{}, fmt.Errorf("migration.Plan %s: attempt %d is %s: %w", t.ID, old.Number, old.State, domain.ErrInvalidTransition)
	}

	return Plan{
		Mode:        m.mode,
		MigrationID: domain.MigrationID(m.ids.New(domain.PrefixMigrate)),
		TaskID:      t.ID,
		AttemptID:   old.ID,
		AttemptNo:   old.Number,
		From:        from.ID,
		To:          to.ID,
		Session:     firstNonEmpty(t.RuntimeSessionID, old.RuntimeSessionID),
		Turn:        firstNonEmpty(t.RuntimeTurnID, old.RuntimeTurnID),
	}, nil
}

// Execute runs the logical handoff: extract a bounded transcript from the old
// session (best effort — an unreachable old node still migrates), create a new
// session on the target, submit a handoff turn with an idempotency key, and
// atomically commit the new attempt + task switch + migration record + event.
func (m *migrator) Execute(ctx context.Context, p Plan) (Result, error) {
	if p.TaskID == "" || p.From == "" || p.To == "" {
		return Result{}, fmt.Errorf("migration.Execute: task, from and to are required")
	}
	if p.From == p.To {
		return Result{}, fmt.Errorf("migration.Execute %s: %w", p.TaskID, ErrSameNode)
	}
	if p.Mode == "" {
		p.Mode = m.mode
	}
	switch p.Mode {
	case domain.MigrationLogical, domain.MigrationPhysical:
	default:
		return Result{}, fmt.Errorf("migration.Execute %s: unknown mode %q: %w", p.TaskID, p.Mode, domain.ErrNotImplemented)
	}
	if p.MigrationID == "" {
		p.MigrationID = domain.MigrationID(m.ids.New(domain.PrefixMigrate))
	}

	t, err := m.store.GetTask(ctx, p.TaskID)
	if err != nil {
		return Result{}, err
	}
	if !canHandoffState(t.State) {
		return Result{}, fmt.Errorf("migration.Execute %s: task state %s: %w", t.ID, t.State, domain.ErrInvalidTransition)
	}
	if strings.EqualFold(strings.TrimSpace(t.Metadata["migration"]), "never") {
		return Result{}, fmt.Errorf("migration.Execute %s: %w", t.ID, ErrMigrationDisabled)
	}

	attemptID := p.AttemptID
	if attemptID == "" {
		attempts, err := m.store.ListAttempts(ctx, t.ID)
		if err != nil {
			return Result{}, err
		}
		if len(attempts) == 0 {
			return Result{}, fmt.Errorf("migration.Execute %s: %w", t.ID, ErrNoAttempt)
		}
		old := attempts[len(attempts)-1]
		for _, a := range attempts {
			if a.Number > old.Number {
				old = a
			}
		}
		attemptID = old.ID
	}
	oldAttempt, err := m.store.GetAttempt(ctx, attemptID)
	if err != nil {
		return Result{}, err
	}
	if oldAttempt.TaskID != t.ID {
		return Result{}, fmt.Errorf("migration.Execute %s: attempt %s belongs to %s", t.ID, attemptID, oldAttempt.TaskID)
	}
	if domain.IsTerminalAttemptState(oldAttempt.State) && oldAttempt.State != domain.AttemptLost {
		return Result{}, fmt.Errorf("migration.Execute %s: attempt %s is %s: %w", t.ID, oldAttempt.ID, oldAttempt.State, domain.ErrInvalidTransition)
	}

	// Idempotency: a completed migration for this attempt means the handoff
	// already happened and must not create a second session.
	if done, ok, err := m.store.FindCompletedMigration(ctx, t.ID, oldAttempt.ID); err != nil {
		return Result{}, err
	} else if ok {
		return m.replay(ctx, t.ID, oldAttempt, done)
	}

	target, err := m.store.GetNode(ctx, p.To)
	if err != nil {
		return Result{}, err
	}
	if target.Status != domain.NodeHealthy {
		return Result{}, fmt.Errorf("migration.Execute %s: target %s is %s: %w", t.ID, target.ID, target.Status, ErrTargetUnhealthy)
	}
	if err := checkCapabilities(t, target); err != nil {
		return Result{}, err
	}
	if err := checkRuntimeVersion(t, target); err != nil {
		return Result{}, err
	}
	targetClient, err := m.runtime.ForNode(ctx, target)
	if err != nil {
		return Result{}, fmt.Errorf("migration.Execute %s: target client: %w", t.ID, err)
	}

	now := m.clock.Now().UTC()
	oldAttemptID := oldAttempt.ID
	mig := domain.Migration{
		ID:        p.MigrationID,
		TaskID:    t.ID,
		AttemptID: &oldAttemptID,
		FromNode:  p.From,
		ToNode:    p.To,
		Mode:      p.Mode,
		State:     domain.MigrationPlanned,
		CreatedAt: now,
		UpdatedAt: now,
	}
	if existing, gerr := m.store.GetMigration(ctx, p.MigrationID); gerr == nil {
		if existing.TaskID != t.ID {
			return Result{}, fmt.Errorf("migration.Execute %s: migration %s belongs to %s", t.ID, p.MigrationID, existing.TaskID)
		}
		if existing.State == domain.MigrationCompleted {
			return Result{}, fmt.Errorf("migration.Execute %s: migration %s already completed: %w", t.ID, p.MigrationID, domain.ErrConflict)
		}
		mig = existing
		mig.AttemptID = &oldAttemptID
		mig.FromNode = p.From
		mig.ToNode = p.To
		mig.Mode = p.Mode
		mig.State = domain.MigrationPlanned
		mig.LastError = ""
		mig.CompletedAt = nil
		mig.UpdatedAt = now
		if err := m.store.UpdateMigration(ctx, mig); err != nil {
			return Result{}, err
		}
	} else if !errors.Is(gerr, domain.ErrNotFound) {
		return Result{}, gerr
	} else if err := m.store.CreateMigration(ctx, mig); err != nil {
		return Result{}, err
	}
	fail := func(cause error) (Result, error) {
		fin := m.clock.Now().UTC()
		mig.State = domain.MigrationFailed
		mig.LastError = cause.Error()
		mig.UpdatedAt = fin
		if uerr := m.store.UpdateMigration(ctx, mig); uerr != nil {
			return Result{}, fmt.Errorf("%w (and recording failure: %v)", cause, uerr)
		}
		return Result{}, cause
	}

	newNo := t.Attempts
	if oldAttempt.Number > newNo {
		newNo = oldAttempt.Number
	}
	newNo++
	idemKey := fmt.Sprintf("%s:%d:migrate", t.ID, newNo)

	seeded, err := m.seed(ctx, t, p, oldAttempt, target, targetClient, &mig, idemKey)
	if err != nil {
		return fail(err)
	}
	p.Mode = seeded.mode
	mig.Mode = seeded.mode

	// Commit atomically after normalizing the task to running. The task may
	// change between Execute's initial read and commit (for example the old
	// dispatcher reporting the attempt lost after the node disappears), so
	// retry the CAS against a fresh task snapshot when the handoff is still
	// valid instead of misclassifying the benign race as a failed migration.
	newAttemptID := domain.AttemptID(m.ids.New(domain.PrefixAttempt))
	committed, err := m.commitHandoff(ctx, t, oldAttempt, mig, newAttemptID, newNo,
		idemKey, seeded.sessionID, seeded.turnID, p.From, p.To, fail)
	if err != nil {
		return Result{}, err
	}
	_ = committed
	return Result{
		MigrationID:    mig.ID,
		NewAttemptID:   newAttemptID,
		NewAttemptNo:   newNo,
		NewSessionID:   seeded.sessionID,
		NewTurnID:      seeded.turnID,
		Mode:           mig.Mode,
		WorkspaceMoved: seeded.workspaceMoved,
	}, nil
}

// seededSession is the target-side session/turn produced by either migration
// mode. mode differs from the plan only when physical falls back to logical.
type seededSession struct {
	mode           domain.MigrationMode
	sessionID      string
	turnID         string
	workspaceMoved bool
}

// seed runs the extract/seed/verify phases. Physical migration falls back to
// logical only when the runtime does not implement export/import (§10.3);
// real runtime failures remain failures.
func (m *migrator) seed(ctx context.Context, t domain.Task, p Plan, oldAttempt domain.Attempt,
	target domain.Node, targetClient runtime.RuntimeClient, mig *domain.Migration, idemKey string) (seededSession, error) {

	if p.Mode == domain.MigrationPhysical {
		out, err := m.seedPhysical(ctx, t, p, oldAttempt, targetClient, mig, idemKey)
		if err == nil {
			return out, nil
		}
		if !errors.Is(err, runtime.ErrPhysicalUnsupported) {
			return seededSession{}, err
		}
		p.Mode = domain.MigrationLogical
		mig.Mode = domain.MigrationLogical
		mig.BundleRef = ""
		mig.LastError = ""
	}
	return m.seedLogical(ctx, t, p, oldAttempt, target, targetClient, mig, idemKey)
}

// seedLogical is the W-13 logical handoff: bounded transcript extraction, a
// new session on the target and a handoff turn.
func (m *migrator) seedLogical(ctx context.Context, t domain.Task, p Plan, oldAttempt domain.Attempt,
	target domain.Node, targetClient runtime.RuntimeClient, mig *domain.Migration, idemKey string) (seededSession, error) {

	mig.State = domain.MigrationExtracting
	mig.UpdatedAt = m.clock.Now().UTC()
	if err := m.store.UpdateMigration(ctx, *mig); err != nil {
		return seededSession{}, err
	}
	handoffInput, summaryRef, oldSession, err := m.buildHandoff(ctx, t, p, oldAttempt)
	if err != nil {
		return seededSession{}, err
	}
	mig.BundleRef = summaryRef

	mig.State = domain.MigrationSeeding
	mig.UpdatedAt = m.clock.Now().UTC()
	if err := m.store.UpdateMigration(ctx, *mig); err != nil {
		return seededSession{}, err
	}
	provider := firstNonEmpty(oldSession.Provider, t.Metadata["provider"], target.Labels["provider"], "openai")
	model := firstNonEmpty(oldSession.Model, t.Metadata["model"], target.Labels["model"], firstCSV(target.Capabilities["models"]))
	workspace := firstNonEmpty(target.Labels["workspace"], target.Labels["default_workspace"],
		t.Metadata["workspace"], oldSession.Workspace, "/home/agent/workspaces/"+string(t.ID))
	session, err := targetClient.CreateSession(ctx, runtime.CreateSessionRequest{
		Title:     "handoff " + string(t.ID),
		Provider:  provider,
		Model:     model,
		Workspace: workspace,
		Metadata: map[string]string{
			"task_id":      string(t.ID),
			"migration_id": string(mig.ID),
			"from_node":    string(p.From),
			"mode":         string(p.Mode),
		},
	})
	if err != nil {
		return seededSession{}, fmt.Errorf("migration.Execute %s: create session: %w", t.ID, err)
	}
	if session.ID == "" {
		return seededSession{}, fmt.Errorf("migration.Execute %s: target returned an empty session id", t.ID)
	}
	turn, err := targetClient.SubmitTurn(ctx, session.ID, handoffInput, idemKey)
	if err != nil {
		return seededSession{}, fmt.Errorf("migration.Execute %s: submit handoff turn: %w", t.ID, err)
	}
	if turn.ID == "" {
		return seededSession{}, fmt.Errorf("migration.Execute %s: target returned an empty turn id", t.ID)
	}

	mig.State = domain.MigrationVerifying
	mig.UpdatedAt = m.clock.Now().UTC()
	if err := m.store.UpdateMigration(ctx, *mig); err != nil {
		return seededSession{}, err
	}
	if turn.Status == "failed" || turn.Status == "cancelled" {
		return seededSession{}, fmt.Errorf("migration.Execute %s: handoff turn %s ended %s", t.ID, turn.ID, turn.Status)
	}
	return seededSession{
		mode:      domain.MigrationLogical,
		sessionID: session.ID,
		turnID:    turn.ID,
	}, nil
}

// seedPhysical is the §10.3 V2 path: export the old session as an opaque
// bundle, let the target runtime import it atomically, then submit a short
// continuation turn. Fleet never writes the runtime database or unpacks the
// workspace archive; it only passes references.
func (m *migrator) seedPhysical(ctx context.Context, t domain.Task, p Plan, oldAttempt domain.Attempt,
	targetClient runtime.RuntimeClient, mig *domain.Migration, idemKey string) (seededSession, error) {

	sessionID := firstNonEmpty(t.RuntimeSessionID, oldAttempt.RuntimeSessionID, p.Session)
	if m.runtime == nil || sessionID == "" {
		return seededSession{}, fmt.Errorf("migration.Execute %s: physical source unavailable: %w", t.ID, runtime.ErrPhysicalUnsupported)
	}
	fromNode, err := m.store.GetNode(ctx, p.From)
	if err != nil {
		fromNode = domain.Node{ID: p.From, Endpoint: "http://" + string(p.From) + ".internal"}
	}
	srcClient, err := m.runtime.ForNode(ctx, fromNode)
	if err != nil {
		return seededSession{}, fmt.Errorf("migration.Execute %s: source client: %w", t.ID, err)
	}
	exporter, ok := srcClient.(runtime.SessionTransfer)
	if !ok {
		return seededSession{}, fmt.Errorf("migration.Execute %s: source %s: %w", t.ID, p.From, runtime.ErrPhysicalUnsupported)
	}
	importer, ok := targetClient.(runtime.SessionTransfer)
	if !ok {
		return seededSession{}, fmt.Errorf("migration.Execute %s: target %s: %w", t.ID, p.To, runtime.ErrPhysicalUnsupported)
	}

	mig.State = domain.MigrationExtracting
	mig.UpdatedAt = m.clock.Now().UTC()
	if err := m.store.UpdateMigration(ctx, *mig); err != nil {
		return seededSession{}, err
	}
	bundle, err := exporter.ExportSession(ctx, sessionID)
	if err != nil {
		return seededSession{}, fmt.Errorf("migration.Execute %s: export session %s: %w", t.ID, sessionID, err)
	}
	if bundle.Version == 0 {
		bundle.Version = runtime.SessionBundleVersion
	}
	if bundle.TaskID == "" {
		bundle.TaskID = string(t.ID)
	}
	if bundle.SourceNode == "" {
		bundle.SourceNode = string(p.From)
	}
	// §10.3: freeze the old session after the snapshot, best effort (the
	// source node may already be gone).
	_, _ = srcClient.Cancel(ctx, sessionID)
	wsMode := bundle.Workspace.Mode
	if wsMode == "" {
		wsMode = "none"
	}
	// Record that an export happened even if the later import fails.
	mig.BundleRef = fmt.Sprintf("physical:export:%s:workspace=%s", sessionID, wsMode)

	mig.State = domain.MigrationSeeding
	mig.UpdatedAt = m.clock.Now().UTC()
	if err := m.store.UpdateMigration(ctx, *mig); err != nil {
		return seededSession{}, err
	}
	imported, err := importer.ImportSession(ctx, bundle, idemKey+":import")
	if err != nil {
		return seededSession{}, fmt.Errorf("migration.Execute %s: import session: %w", t.ID, err)
	}
	if imported.ID == "" {
		return seededSession{}, fmt.Errorf("migration.Execute %s: target returned an empty imported session id", t.ID)
	}
	turn, err := targetClient.SubmitTurn(ctx, imported.ID, physicalContinuationPrompt(t, p, bundle), idemKey)
	if err != nil {
		return seededSession{}, fmt.Errorf("migration.Execute %s: submit continuation turn: %w", t.ID, err)
	}
	if turn.ID == "" {
		return seededSession{}, fmt.Errorf("migration.Execute %s: target returned an empty turn id", t.ID)
	}

	mig.State = domain.MigrationVerifying
	mig.UpdatedAt = m.clock.Now().UTC()
	if err := m.store.UpdateMigration(ctx, *mig); err != nil {
		return seededSession{}, err
	}
	if turn.Status == "failed" || turn.Status == "cancelled" {
		return seededSession{}, fmt.Errorf("migration.Execute %s: continuation turn %s ended %s", t.ID, turn.ID, turn.Status)
	}

	ref := fmt.Sprintf("physical:session:%s->%s:workspace=%s", sessionID, imported.ID, wsMode)
	if bundle.Workspace.SHA256 != "" {
		ref += ":sha256=" + shortDigest(bundle.Workspace.SHA256)
	}
	mig.BundleRef = ref
	return seededSession{
		mode:           domain.MigrationPhysical,
		sessionID:      imported.ID,
		turnID:         turn.ID,
		workspaceMoved: wsMode == "archive" && bundle.Workspace.Ref != "",
	}, nil
}

// physicalContinuationPrompt is short on purpose: the imported bundle already
// carries the full conversation, so only the task framing is restated.
func physicalContinuationPrompt(t domain.Task, p Plan, bundle runtime.SessionBundle) string {
	var b strings.Builder
	b.WriteString("会话已物理迁移到本节点（" + string(p.From) + " → " + string(p.To) + "）。\n")
	b.WriteString("任务目标：" + t.Goal + "\n")
	if t.Acceptance != "" {
		b.WriteString("验收标准：" + t.Acceptance + "\n")
	}
	switch bundle.Workspace.Mode {
	case "shared":
		b.WriteString("工作区通过共享存储可用（引用：" + bundle.Workspace.Ref + "）。\n")
	case "archive":
		b.WriteString("工作区已随会话归档迁移（引用：" + bundle.Workspace.Ref + "）。\n")
	}
	if t.LastError != nil {
		b.WriteString(fmt.Sprintf("最近错误：%s: %s\n", t.LastError.Code, t.LastError.Message))
	}
	b.WriteString("请从当前状态继续；不要重复已完成的副作用。\n")
	return b.String()
}

func shortDigest(s string) string {
	if len(s) > 12 {
		return s[:12]
	}
	return s
}

// commitHandoff normalizes task state and commits the migration transaction,
// refreshing the task and retrying on optimistic version conflicts. A
// concurrent dispatcher report on the old node must not turn an otherwise
// valid automatic handoff into a spurious failed migration.
func (m *migrator) commitHandoff(ctx context.Context, task domain.Task, oldAttempt domain.Attempt,
	mig domain.Migration, newAttemptID domain.AttemptID, newNo int, idemKey, sessionID, turnID string,
	fromNode, toNode domain.NodeID, fail func(error) (Result, error)) (domain.Task, error) {
	t := task
	baseAttempts := task.Attempts
	newAttempt := domain.Attempt{
		ID:               newAttemptID,
		TaskID:           t.ID,
		Number:           newNo,
		NodeID:           toNode,
		State:            domain.AttemptRunning,
		IdempotencyKey:   idemKey,
		RuntimeSessionID: sessionID,
		RuntimeTurnID:    turnID,
	}
	migratingEvent := false
	var lastErr error
	for i := 0; i < 8; i++ {
		if i == 0 {
			cur, gerr := m.store.GetTask(ctx, t.ID)
			if gerr != nil {
				return domain.Task{}, mustFail(fail, gerr)
			}
			t = cur
		} else {
			cur, gerr := m.store.GetTask(ctx, t.ID)
			if gerr != nil {
				return domain.Task{}, mustFail(fail, gerr)
			}
			if !canHandoffState(cur.State) {
				lastErr = fmt.Errorf("migration.Execute %s: task state %s changed during handoff: %w", t.ID, cur.State, domain.ErrConflict)
				break
			}
			if strings.EqualFold(strings.TrimSpace(cur.Metadata["migration"]), "never") {
				lastErr = fmt.Errorf("migration.Execute %s: %w", t.ID, ErrMigrationDisabled)
				break
			}
			if cur.Attempts != baseAttempts {
				lastErr = fmt.Errorf("migration.Execute %s: task attempts changed during handoff: %w", t.ID, domain.ErrConflict)
				break
			}
			curAttempt, aerr := m.store.GetAttempt(ctx, oldAttempt.ID)
			if aerr != nil {
				lastErr = aerr
				break
			}
			if domain.IsTerminalAttemptState(curAttempt.State) && curAttempt.State != domain.AttemptLost {
				lastErr = fmt.Errorf("migration.Execute %s: source attempt became %s: %w", t.ID, curAttempt.State, domain.ErrConflict)
				break
			}
			if done, ok, ferr := m.store.FindCompletedMigration(ctx, cur.ID, oldAttempt.ID); ferr != nil {
				lastErr = ferr
				break
			} else if ok && done.ID != mig.ID {
				lastErr = fmt.Errorf("migration.Execute %s: source attempt already migrated by %s: %w", t.ID, done.ID, domain.ErrConflict)
				break
			}
			t = cur
		}
		if !canHandoffState(t.State) {
			lastErr = fmt.Errorf("migration.Execute %s: task state %s: %w", t.ID, t.State, domain.ErrInvalidTransition)
			break
		}

		upd, eerr := m.ensureRunning(ctx, t)
		if errors.Is(eerr, domain.ErrConflict) {
			lastErr = eerr
			continue
		}
		if eerr != nil {
			return domain.Task{}, mustFail(fail, eerr)
		}
		t = upd
		if !migratingEvent {
			if _, aerr := m.store.AppendTaskEvent(ctx, domain.TaskEvent{
				TaskID: t.ID, Type: domain.EventTaskMigrating,
				Payload: []byte(fmt.Sprintf(`{"migration_id":%q,"mode":%q,"from_node":%q,"to_node":%q,"old_attempt":%d}`,
					string(mig.ID), string(mig.Mode), string(fromNode), string(toNode), oldAttempt.Number)),
				CreatedAt: m.clock.Now().UTC(),
			}); aerr != nil {
				return domain.Task{}, mustFail(fail, fmt.Errorf("migration.Execute %s: migrating event: %w", t.ID, aerr))
			}
			migratingEvent = true
		}

		now := m.clock.Now().UTC()
		newAttempt.TaskID = t.ID
		newAttempt.Number = newNo
		newAttempt.NodeID = toNode
		newAttempt.State = domain.AttemptRunning
		newAttempt.IdempotencyKey = idemKey
		newAttempt.RuntimeSessionID = sessionID
		newAttempt.RuntimeTurnID = turnID
		newAttempt.DispatchAt = &now
		newAttempt.StartedAt = &now
		newAttempt.CreatedAt = now
		newAttempt.UpdatedAt = now
		mig.State = domain.MigrationCompleted
		mig.UpdatedAt = now
		mig.CompletedAt = &now
		mig.LastError = ""
		nodeTo := toNode
		committed, cerr := m.store.CommitMigration(ctx, store.MigrationCommit{
			TaskID:        t.ID,
			ExpectVersion: t.Version,
			OldAttemptID:  oldAttempt.ID,
			Migration:     mig,
			NewAttempt:    newAttempt,
			Apply: func(task *domain.Task) error {
				task.AssignedNode = &nodeTo
				task.RuntimeSessionID = sessionID
				task.RuntimeTurnID = turnID
				task.Attempts = newNo
				task.StateReason = "migrated from " + string(fromNode) + " to " + string(toNode)
				task.NextAttemptAt = nil
				task.LastError = nil
				if task.StartedAt == nil {
					task.StartedAt = &now
				}
				if task.Metadata == nil {
					task.Metadata = map[string]string{}
				}
				task.Metadata["migrated_from"] = string(fromNode)
				task.Metadata["migrated_at"] = now.Format(time.RFC3339)
				if mig.Mode == domain.MigrationPhysical {
					task.Metadata["migration_mode"] = string(domain.MigrationPhysical)
					task.Metadata["migrated_session_to"] = sessionID
					if oldAttempt.RuntimeSessionID != "" {
						task.Metadata["migrated_session_from"] = oldAttempt.RuntimeSessionID
					}
				}
				return nil
			},
		})
		if errors.Is(cerr, domain.ErrConflict) {
			lastErr = cerr
			continue
		}
		if cerr != nil {
			return domain.Task{}, mustFail(fail, cerr)
		}
		return committed, nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("migration.Execute %s: commit conflict: %w", t.ID, domain.ErrConflict)
	}
	return domain.Task{}, mustFail(fail, lastErr)
}

func mustFail(fail func(error) (Result, error), cause error) error {
	_, err := fail(cause)
	if err == nil {
		return cause
	}
	return err
}

// replay returns the existing completed handoff for an already-migrated
// attempt, resolving the new attempt via its deterministic idempotency key.
func (m *migrator) replay(ctx context.Context, taskID domain.TaskID, old domain.Attempt, done domain.Migration) (Result, error) {
	res := Result{
		MigrationID:    done.ID,
		Mode:           done.Mode,
		WorkspaceMoved: strings.Contains(done.BundleRef, "workspace=archive"),
		Reused:         true,
	}
	attempts, err := m.store.ListAttempts(ctx, taskID)
	if err != nil {
		return Result{}, err
	}
	prefix := fmt.Sprintf("%s:", string(taskID))
	for i := range attempts {
		a := attempts[i]
		if a.Number <= old.Number {
			continue
		}
		if a.NodeID != done.ToNode {
			continue
		}
		if !strings.HasPrefix(a.IdempotencyKey, prefix) || !strings.HasSuffix(a.IdempotencyKey, ":migrate") {
			continue
		}
		res.NewAttemptID = a.ID
		res.NewAttemptNo = a.Number
		res.NewSessionID = a.RuntimeSessionID
		res.NewTurnID = a.RuntimeTurnID
		break
	}
	return res, nil
}

// buildHandoff extracts a bounded transcript from the old session and renders
// the handoff prompt. Extraction failures are degraded, not fatal: the new
// node still gets task goal/acceptance and a note that the old transcript was
// unavailable (old node offline/quarantined is the primary trigger).
func (m *migrator) buildHandoff(ctx context.Context, t domain.Task, p Plan, old domain.Attempt) (prompt, bundleRef string, oldSession runtime.Session, err error) {
	sessionID := firstNonEmpty(t.RuntimeSessionID, old.RuntimeSessionID, p.Session)
	var transcript strings.Builder
	elided := 0
	oldReachable := false

	if m.runtime != nil && sessionID != "" {
		fromNode, nerr := m.store.GetNode(ctx, p.From)
		if nerr != nil {
			fromNode = domain.Node{ID: p.From, Endpoint: "http://" + string(p.From) + ".internal"}
		}
		if client, cerr := m.runtime.ForNode(ctx, fromNode); cerr == nil {
			if sess, serr := client.GetSession(ctx, sessionID); serr == nil {
				oldReachable = true
				oldSession = sess
			}
			if msgs, cerr := extractMessages(ctx, client, sessionID); cerr == nil {
				oldReachable = true
				if len(msgs) > 0 {
					kept := selectRecent(msgs, maxSummaryBytes-len(handoffHeader(t, p)))
					elided = len(msgs) - len(kept)
					for _, msg := range kept {
						writeMessage(&transcript, msg)
					}
				}
			}
			if oldReachable {
				// §10.2: stop the old turn before seeding the new session. It is
				// best-effort — the old node may already be gone between calls.
				_, _ = client.Cancel(ctx, sessionID)
			}
		}
	}

	note := ""
	if !oldReachable {
		note = "（原节点不可达，未能读取旧会话记录；请根据任务目标与最近错误继续。）"
	}
	prompt = handoffHeader(t, p)
	if elided > 0 {
		prompt += fmt.Sprintf("\n（更早的 %d 条消息已省略，仅保留最近上下文。）\n", elided)
	}
	if note != "" {
		prompt += "\n" + note + "\n"
	}
	if transcript.Len() > 0 {
		prompt += "\n--- 原会话摘要 ---\n" + transcript.String()
	}
	if len(prompt) > maxSummaryBytes {
		prompt = truncateUTF8(prompt, maxSummaryBytes)
	}
	sum := sha256.Sum256([]byte(prompt))
	bundleRef = "logical:handoff:" + hex.EncodeToString(sum[:8])
	if elided > 0 {
		bundleRef += fmt.Sprintf(":elided=%d", elided)
	}
	if !oldReachable {
		bundleRef += ":old-unreachable"
	}
	return prompt, bundleRef, oldSession, nil
}

func handoffHeader(t domain.Task, p Plan) string {
	var b strings.Builder
	b.WriteString("你在接手一个迁移任务。以下是原节点上的对话摘要与当前状态。\n")
	b.WriteString("任务目标：" + t.Goal + "\n")
	if t.Acceptance != "" {
		b.WriteString("验收标准：" + t.Acceptance + "\n")
	}
	b.WriteString(fmt.Sprintf("迁移来源：%s → %s（attempt %d）\n", p.From, p.To, p.AttemptNo))
	if t.LastError != nil {
		b.WriteString(fmt.Sprintf("最近错误：%s: %s\n", t.LastError.Code, t.LastError.Message))
	}
	b.WriteString("请从当前状态继续；不要重复已完成的副作用。\n")
	return b.String()
}

// extractMessages pages through GET /v1/sessions/{id}/messages after_seq=0.
// System messages are dropped (§10.2: local paths/system prompt not migrated).
func extractMessages(ctx context.Context, client runtime.RuntimeClient, sessionID string) ([]runtime.Message, error) {
	out := make([]runtime.Message, 0)
	var after int64
	for len(out) < maxExtractMsgs {
		page, next, err := client.ListMessages(ctx, sessionID, after, messagePageSize)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			break
		}
		lastSeq := after
		for _, msg := range page {
			if msg.Seq > lastSeq {
				lastSeq = msg.Seq
			}
			if strings.EqualFold(msg.Role, "system") {
				continue
			}
			out = append(out, msg)
			if len(out) >= maxExtractMsgs {
				break
			}
		}
		if next <= after && lastSeq <= after {
			break
		}
		if next > after {
			after = next
		} else {
			after = lastSeq
		}
	}
	return out, nil
}

// selectRecent keeps the newest messages that fit within budget, preserving
// chronological order. Older messages are summarized by the caller's elided
// count rather than silently injected into the prompt.
func selectRecent(msgs []runtime.Message, budget int) []runtime.Message {
	if budget < 0 {
		budget = 0
	}
	var b strings.Builder
	start := len(msgs)
	for i := len(msgs) - 1; i >= 0; i-- {
		msg := msgs[i]
		size := len(formatMessage(msg))
		if b.Len()+size > budget && start != len(msgs) {
			break
		}
		b.WriteString(formatMessage(msg))
		start = i
	}
	return msgs[start:]
}

func writeMessage(b *strings.Builder, msg runtime.Message) {
	b.WriteString(formatMessage(msg))
}

func formatMessage(msg runtime.Message) string {
	role := msg.Role
	if role == "" {
		role = "unknown"
	}
	if msg.Name != "" {
		role += "(" + msg.Name + ")"
	}
	content := msg.Content
	if content == "" {
		content = "(empty)"
	}
	return fmt.Sprintf("[%s] %s\n", role, content)
}

func truncateUTF8(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	cut := s[:limit]
	for len(cut) > 0 && cut[len(cut)-1]&0xC0 == 0x80 {
		cut = cut[:len(cut)-1]
	}
	return cut
}

// checkCapabilities applies §6.3 matching: every required key must exist and
// every comma-separated required value must be in the node's value set; "*"
// only requires the key. A task-level model override must be allowed by the
// node's models capability when the node publishes one.
func checkCapabilities(t domain.Task, n domain.Node) error {
	for k, want := range t.Capabilities.Required {
		got, ok := n.Capabilities[k]
		if !ok {
			return fmt.Errorf("migration: target %s missing capability %s: %w", n.ID, k, ErrCapabilityMismatch)
		}
		if want == "*" {
			continue
		}
		gotSet := csvSet(got)
		for _, w := range strings.Split(want, ",") {
			w = strings.TrimSpace(w)
			if w == "" {
				continue
			}
			if !gotSet[w] {
				return fmt.Errorf("migration: target %s capability %s=%q (want %q): %w", n.ID, k, got, want, ErrCapabilityMismatch)
			}
		}
	}
	if model := strings.TrimSpace(t.Metadata["model"]); model != "" {
		if models, ok := n.Capabilities["models"]; ok && strings.TrimSpace(models) != "" {
			if !csvSet(models)[model] {
				return fmt.Errorf("migration: target %s capability models=%q does not allow %q: %w", n.ID, models, model, ErrCapabilityMismatch)
			}
		}
	}
	return nil
}

// checkRuntimeVersion enforces the task's min_runtime_version floor for
// handoff targets, mirroring the routing hard filter (§7.2 #5).
func checkRuntimeVersion(t domain.Task, n domain.Node) error {
	if !domain.RuntimeVersionAtLeast(n.Version, t.MinRuntimeVersion) {
		return fmt.Errorf("migration: target %s version %q does not satisfy min_runtime_version %q: %w",
			n.ID, n.Version, t.MinRuntimeVersion, ErrVersionMismatch)
	}
	return nil
}

func csvSet(csv string) map[string]bool {
	out := make(map[string]bool)
	for _, part := range strings.Split(csv, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out[p] = true
		}
	}
	return out
}

// ensureRunning walks legal transitions up to running so a handoff requested
// while queued/scheduled/retry_wait can commit atomically afterwards.
func (m *migrator) ensureRunning(ctx context.Context, t domain.Task) (domain.Task, error) {
	steps := []struct {
		from, to domain.TaskState
		event    string
	}{
		{domain.TaskRetryWait, domain.TaskQueued, domain.EventTaskQueued},
		{domain.TaskQueued, domain.TaskScheduled, domain.EventTaskRouted},
		{domain.TaskScheduled, domain.TaskDispatching, domain.EventTaskDispatched},
		{domain.TaskDispatching, domain.TaskRunning, domain.EventTaskRunning},
	}
	cur := t
	for _, step := range steps {
		if cur.State != step.from {
			continue
		}
		payload := []byte(fmt.Sprintf(`{"task_id":%q,"state":%q}`, string(cur.ID), string(step.to)))
		next, err := m.store.UpdateTaskWithEvent(ctx, cur.ID, cur.Version, func(task *domain.Task) error {
			task.State = step.to
			if step.to == domain.TaskRunning && task.StartedAt == nil {
				now := m.clock.Now().UTC()
				task.StartedAt = &now
			}
			return nil
		}, domain.TaskEvent{Type: step.event, Payload: payload, CreatedAt: m.clock.Now().UTC()})
		if err != nil {
			return domain.Task{}, err
		}
		cur = next
	}
	return cur, nil
}

// canHandoffState lists task states from which a handoff can legally move the
// task to running. Terminal states, awaiting_human and aggregating are out of
// scope (manual retry / result aggregation already own them).
func canHandoffState(s domain.TaskState) bool {
	switch s {
	case domain.TaskQueued, domain.TaskScheduled, domain.TaskDispatching, domain.TaskRunning, domain.TaskRetryWait:
		return true
	default:
		return false
	}
}

func firstCSV(v string) string {
	if i := strings.IndexByte(v, ','); i >= 0 {
		v = v[:i]
	}
	return strings.TrimSpace(v)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }

type fallbackIDs struct{}

func (fallbackIDs) New(prefix string) string {
	return fmt.Sprintf("%s%x", prefix, time.Now().UnixNano())
}
