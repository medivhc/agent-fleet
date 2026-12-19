package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/audit"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/registry"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// TestE2EAutoMigrationOnNodeLoss covers W-18 §10.4: when a running task's node
// becomes unavailable, the scheduler automatically performs a logical handoff
// to a healthy capable node, preserving task context in a new session/turn.
func TestE2EAutoMigrationOnNodeLoss(t *testing.T) {
	rtA := testutil.NewFakeRuntime(t)
	rtB := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{
		"node-a": rtA, "node-b": rtB,
	}, func(o *envOptions) {
		o.nodeWeights = map[domain.NodeID]float64{"node-a": 10, "node-b": 1}
		o.retryBase = 2 * time.Millisecond
	})

	id := env.createTaskOK(taskBody("", 3, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	oldTurn := env.waitSubmitted(rtA, 1, 3*time.Second)[0]
	env.waitTask(id, 2*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})

	// Simulate node-a going offline: endpoint disappears and registry marks it
	// unavailable. The scheduler should migrate instead of retrying cold.
	rtA.Close()
	if err := env.reg.Mark(context.Background(), "node-a", domain.NodeQuarantined, "simulated loss"); err != nil {
		t.Fatalf("Mark node-a: %v", err)
	}

	submitted := env.waitSubmitted(rtB, 1, 4*time.Second)[0]
	if !strings.Contains(submitted.Input, "你在接手一个迁移任务") ||
		!strings.Contains(submitted.Input, "任务目标：fix the login endpoint") ||
		!strings.Contains(submitted.Input, "原节点不可达") {
		t.Fatalf("handoff turn input missing migration context: %q", submitted.Input)
	}
	if !strings.Contains(submitted.IdempotencyKey, ":2:migrate") {
		t.Fatalf("handoff turn idempotency key = %q", submitted.IdempotencyKey)
	}
	creates := rtB.CreateSessionRequests()
	if len(creates) != 1 || creates[0].Metadata["from_node"] != "node-a" ||
		creates[0].Metadata["task_id"] != id || creates[0].Metadata["migration_id"] == "" {
		t.Fatalf("target create session requests = %+v", creates)
	}

	// Several reconcile ticks must not duplicate the migration/session/turn.
	time.Sleep(80 * time.Millisecond)
	if got := len(rtB.SubmittedTurns()); got != 1 {
		t.Fatalf("target submitted turns after settle = %d, want 1", got)
	}
	if got := len(rtB.CreateSessionRequests()); got != 1 {
		t.Fatalf("target created sessions after settle = %d, want 1", got)
	}
	migs, err := env.db.ListMigrations(context.Background(), domain.TaskID(id))
	if err != nil || len(migs) != 1 {
		t.Fatalf("migrations after migrate = %+v err=%v", migs, err)
	}
	mig := migs[0]
	if mig.State != domain.MigrationCompleted || mig.Mode != domain.MigrationLogical ||
		mig.FromNode != "node-a" || mig.ToNode != "node-b" || mig.AttemptID == nil {
		t.Fatalf("migration = %+v", mig)
	}

	if !rtB.CompleteTurn(submitted.SessionID, submitted.Turn.ID, "completed", "stop", "", "", "continued on node-b") {
		t.Fatal("CompleteTurn on node-b failed")
	}
	task := env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Attempts != 2 || task.AssignedNode == nil || *task.AssignedNode != "node-b" ||
		task.Metadata["migrated_from"] != "node-a" {
		t.Fatalf("task after auto migration = %+v", task)
	}
	if task.Result == nil || task.Result.Summary != "continued on node-b" || task.Result.Attempt != 2 {
		t.Fatalf("task result = %+v", task.Result)
	}
	attempts := env.attempts(id)
	if len(attempts) != 2 {
		t.Fatalf("attempts = %+v", attempts)
	}
	if attempts[0].NodeID != "node-a" || attempts[0].State != domain.AttemptLost ||
		attempts[0].RuntimeSessionID != oldTurn.SessionID || attempts[0].RuntimeTurnID != oldTurn.Turn.ID {
		t.Fatalf("old attempt after migration = %+v", attempts[0])
	}
	if attempts[1].NodeID != "node-b" || attempts[1].State != domain.AttemptSucceeded ||
		attempts[1].RuntimeSessionID != submitted.SessionID || attempts[1].RuntimeTurnID != submitted.Turn.ID {
		t.Fatalf("new attempt = %+v", attempts[1])
	}
	if mig.AttemptID == nil || *mig.AttemptID != attempts[0].ID {
		t.Fatalf("migration attempt id = %v, want %s", mig.AttemptID, attempts[0].ID)
	}
	status, raw := env.do(http.MethodGet, "/v1/tasks/"+id+"/migrations", "", nil)
	if status != http.StatusOK {
		t.Fatalf("list migrations status = %d body = %s", status, raw)
	}
	var listing struct {
		Migrations []struct {
			ID       string `json:"id"`
			State    string `json:"state"`
			FromNode string `json:"from_node"`
			ToNode   string `json:"to_node"`
		} `json:"migrations"`
	}
	if err := json.Unmarshal(raw, &listing); err != nil {
		t.Fatalf("decode migrations: %v", err)
	}
	if len(listing.Migrations) != 1 || listing.Migrations[0].ID != string(mig.ID) ||
		listing.Migrations[0].State != "completed" ||
		listing.Migrations[0].FromNode != "node-a" || listing.Migrations[0].ToNode != "node-b" {
		t.Fatalf("migrations API = %+v", listing.Migrations)
	}

	events, _, err := env.db.ListTaskEvents(context.Background(), domain.TaskID(id), 0, 200)
	if err != nil {
		t.Fatalf("ListTaskEvents: %v", err)
	}
	if !hasSubsequence(eventTypes(events),
		domain.EventTaskRunning, domain.EventTaskMigrating, domain.EventTaskMigrated, domain.EventTaskSucceeded) {
		t.Fatalf("events = %v", eventTypes(events))
	}
}

// TestE2EAutoMigrationFailureThrottles verifies a failing target does not
// cause a hot loop of duplicate sessions/migration rows, records a failed
// migration and emits an audit action for operators.
func TestE2EAutoMigrationFailureThrottles(t *testing.T) {
	rtA := testutil.NewFakeRuntime(t)
	rtB := testutil.NewFakeRuntime(t)
	rtB.SetFailCreateSession(true)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{
		"node-a": rtA, "node-b": rtB,
	}, func(o *envOptions) {
		o.nodeWeights = map[domain.NodeID]float64{"node-a": 10, "node-b": 1}
		o.retryBase = 2 * time.Millisecond
		o.autoMigrateBackoff = 250 * time.Millisecond
		o.autoMigrateMaxFailures = 3
	})

	id := env.createTaskOK(taskBody("", 3, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	env.waitSubmitted(rtA, 1, 3*time.Second)
	env.waitTask(id, 2*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})

	rtA.Close()
	if err := env.reg.Mark(context.Background(), "node-a", domain.NodeQuarantined, "simulated loss"); err != nil {
		t.Fatalf("Mark node-a: %v", err)
	}

	var failed domain.Migration
	testutil.Eventually(t, 3*time.Second, func() bool {
		migs, err := env.db.ListMigrations(context.Background(), domain.TaskID(id))
		if err != nil {
			return false
		}
		for _, m := range migs {
			if m.State == domain.MigrationFailed {
				failed = m
				return true
			}
		}
		return false
	})
	if failed.LastError == "" || failed.FromNode != "node-a" || failed.ToNode != "node-b" {
		t.Fatalf("failed migration = %+v", failed)
	}

	// Several reconcile/queue ticks inside the backoff window must keep the
	// failed handoff throttled to one attempt and must not dispatch a cold
	// attempt before migration gets a chance to retry.
	env.waitTask(id, time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRetryWait || task.State == domain.TaskQueued
	})
	time.Sleep(100 * time.Millisecond)
	migs, err := env.db.ListMigrations(context.Background(), domain.TaskID(id))
	if err != nil {
		t.Fatalf("ListMigrations: %v", err)
	}
	failedCount := 0
	for _, m := range migs {
		if m.State == domain.MigrationFailed {
			failedCount++
		}
	}
	if failedCount != 1 {
		t.Fatalf("failed migrations = %d (all=%+v), want 1 during backoff", failedCount, migs)
	}
	if attempts := env.attempts(id); len(attempts) != 1 || attempts[0].State != domain.AttemptLost {
		t.Fatalf("attempts during migration backoff = %+v, want single lost source attempt", attempts)
	}
	if got := len(rtB.SubmittedTurns()); got != 0 {
		t.Fatalf("target received %d cold/handoff turns during backoff, want 0", got)
	}

	events, _, err := env.audit.List(context.Background(), 0, 200)
	if err != nil {
		t.Fatalf("audit.List: %v", err)
	}
	found := false
	for _, ev := range events {
		if ev.Action == "task.auto_migration_failed" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("audit missing task.auto_migration_failed: %+v", []audit.Event(events))
	}
}

// TestE2EAutoMigrationExhaustedAwaitsHuman verifies the §9.6/§10 limit:
// repeated migration failures move the task to awaiting_human with a stable
// error, and a later manual retry is not trapped by the exhausted history.
func TestE2EAutoMigrationExhaustedAwaitsHuman(t *testing.T) {
	rtA := testutil.NewFakeRuntime(t)
	rtB := testutil.NewFakeRuntime(t)
	rtB.SetFailCreateSession(true)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{
		"node-a": rtA, "node-b": rtB,
	}, func(o *envOptions) {
		o.nodeWeights = map[domain.NodeID]float64{"node-a": 10, "node-b": 1}
		o.retryBase = 2 * time.Millisecond
		o.autoMigrateBackoff = 15 * time.Millisecond
		o.autoMigrateMaxFailures = 2
	})

	id := env.createTaskOK(taskBody("", 3, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	env.waitSubmitted(rtA, 1, 3*time.Second)
	env.waitTask(id, 2*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	rtA.Close()
	if err := env.reg.Mark(context.Background(), "node-a", domain.NodeQuarantined, "simulated loss"); err != nil {
		t.Fatalf("Mark node-a: %v", err)
	}

	task := env.waitTask(id, 4*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskAwaitingHuman
	})
	if task.LastError == nil || task.LastError.Code != "migration_failed" ||
		task.LastError.Retryable || task.LastError.Attempt != 1 {
		t.Fatalf("awaiting_human last_error = %+v", task.LastError)
	}
	if task.Metadata["auto_migration_exhausted_attempt"] == "" ||
		task.NextAttemptAt != nil || task.FinishedAt == nil {
		t.Fatalf("awaiting_human task = %+v", task)
	}
	attempts := env.attempts(id)
	if len(attempts) != 1 || attempts[0].State != domain.AttemptLost {
		t.Fatalf("attempts after migration exhaustion = %+v", attempts)
	}
	migs, err := env.db.ListMigrations(context.Background(), domain.TaskID(id))
	if err != nil {
		t.Fatalf("ListMigrations: %v", err)
	}
	failed := 0
	for _, m := range migs {
		if m.State == domain.MigrationFailed {
			failed++
		}
	}
	if failed < 2 {
		t.Fatalf("failed migrations = %d (all=%+v), want >= 2", failed, migs)
	}

	events, _, err := env.db.ListTaskEvents(context.Background(), domain.TaskID(id), 0, 200)
	if err != nil {
		t.Fatalf("ListTaskEvents: %v", err)
	}
	if !containsString(eventTypes(events), domain.EventTaskAwaitingHuman) {
		t.Fatalf("events missing awaiting_human: %v", eventTypes(events))
	}
	auditEvents, _, err := env.audit.List(context.Background(), 0, 300)
	if err != nil {
		t.Fatalf("audit.List: %v", err)
	}
	if !hasAuditAction(auditEvents, "task.auto_migration_exhausted") {
		t.Fatalf("audit missing task.auto_migration_exhausted")
	}

	// A manual retry after clearing the target failure must dispatch a fresh
	// attempt on node-b rather than immediately bouncing back to awaiting_human.
	rtB.SetFailCreateSession(false)
	status, raw := env.do(http.MethodPost, "/v1/tasks/"+id+"/retry", "", map[string]string{"X-Fleet-Issuer": "ops"})
	if status != http.StatusAccepted {
		t.Fatalf("retry status = %d body = %s", status, raw)
	}
	submitted := env.waitSubmitted(rtB, 1, 3*time.Second)[0]
	if submitted.IdempotencyKey != "fleet-"+id+"-attempt-2-turn" {
		t.Fatalf("manual retry turn key = %q", submitted.IdempotencyKey)
	}
	env.waitTask(id, 2*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning && task.Attempts == 2
	})
	if !rtB.CompleteTurn(submitted.SessionID, submitted.Turn.ID, "completed", "stop", "", "", "retried on node-b") {
		t.Fatal("CompleteTurn on node-b failed")
	}
	task = env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Result == nil || task.Result.Summary != "retried on node-b" || task.Result.Attempt != 2 {
		t.Fatalf("retried task result = %+v", task.Result)
	}
}

// TestE2EAutoMigrationManualModeNoAuto verifies metadata.migration=manual only
// allows explicit handoff and falls back to a context-free retry on node loss.
func TestE2EAutoMigrationManualModeNoAuto(t *testing.T) {
	rtA := testutil.NewFakeRuntime(t)
	rtB := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{
		"node-a": rtA, "node-b": rtB,
	}, func(o *envOptions) {
		o.nodeWeights = map[domain.NodeID]float64{"node-a": 10, "node-b": 1}
		o.retryBase = 2 * time.Millisecond
	})

	body := strings.Replace(taskBody("", 3, "5s", "text"),
		`"metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}`,
		`"metadata": {"model": "gpt-test", "workspace": "/workspace/e2e", "migration": "manual"}`, 1)
	id := env.createTaskOK(body, map[string]string{"X-Fleet-Issuer": "ci"})
	env.waitSubmitted(rtA, 1, 3*time.Second)
	env.waitTask(id, 2*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	rtA.Close()
	if err := env.reg.Mark(context.Background(), "node-a", domain.NodeQuarantined, "simulated loss"); err != nil {
		t.Fatalf("Mark node-a: %v", err)
	}

	submitted := env.waitSubmitted(rtB, 1, 4*time.Second)[0]
	if strings.Contains(submitted.Input, "你在接手一个迁移任务") {
		t.Fatalf("manual mode dispatched handoff prompt: %q", submitted.Input)
	}
	if submitted.IdempotencyKey != "fleet-"+id+"-attempt-2-turn" {
		t.Fatalf("manual mode retry key = %q", submitted.IdempotencyKey)
	}
	if migs, err := env.db.ListMigrations(context.Background(), domain.TaskID(id)); err != nil || len(migs) != 0 {
		t.Fatalf("migration=manual produced migrations=%+v err=%v", migs, err)
	}
	if !rtB.CompleteTurn(submitted.SessionID, submitted.Turn.ID, "completed", "stop", "", "", "fresh retry on node-b") {
		t.Fatal("CompleteTurn on node-b failed")
	}
	env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
}

// TestE2EAutoMigrationSessionNotFound covers §10.4: a lost attempt caused by
// session_not_found on a healthy node still migrates context to another node.
func TestE2EAutoMigrationSessionNotFound(t *testing.T) {
	rtA := testutil.NewFakeRuntime(t)
	rtB := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{
		"node-a": rtA, "node-b": rtB,
	}, func(o *envOptions) {
		o.nodeWeights = map[domain.NodeID]float64{"node-a": 10, "node-b": 1}
		o.retryBase = 2 * time.Millisecond
	})

	id := env.createTaskOK(taskBody("", 3, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	old := env.waitSubmitted(rtA, 1, 3*time.Second)[0]
	env.waitTask(id, 2*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	rtA.RemoveSession(old.SessionID)

	submitted := env.waitSubmitted(rtB, 1, 4*time.Second)[0]
	if !strings.Contains(submitted.Input, "你在接手一个迁移任务") ||
		!strings.Contains(submitted.IdempotencyKey, ":2:migrate") {
		t.Fatalf("session_not_found handoff = %+v", submitted)
	}
	var migs []domain.Migration
	testutil.Eventually(t, 2*time.Second, func() bool {
		var lerr error
		migs, lerr = env.db.ListMigrations(context.Background(), domain.TaskID(id))
		return lerr == nil && len(migs) == 1 && migs[0].State == domain.MigrationCompleted
	})
	if migs[0].FromNode != "node-a" || migs[0].ToNode != "node-b" {
		t.Fatalf("session_not_found migration = %+v", migs[0])
	}
	env.waitTask(id, 2*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning && task.AssignedNode != nil && *task.AssignedNode == "node-b"
	})
	if !rtB.CompleteTurn(submitted.SessionID, submitted.Turn.ID, "completed", "stop", "", "", "recovered on node-b") {
		t.Fatal("CompleteTurn on node-b failed")
	}
	env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
}

// TestE2EAutoMigrationNoCapableTarget verifies capability filtering happens
// before Plan/Execute: no migration row or target session is created when the
// only surviving node cannot satisfy the task.
func TestE2EAutoMigrationNoCapableTarget(t *testing.T) {
	rtA := testutil.NewFakeRuntime(t)
	rtB := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{
		"node-a": rtA, "node-b": rtB,
	}, func(o *envOptions) {
		o.nodeWeights = map[domain.NodeID]float64{"node-a": 10, "node-b": 1}
		o.retryBase = 2 * time.Millisecond
		o.nodeMut = map[domain.NodeID]func(*registry.NodeSpec){
			"node-b": func(spec *registry.NodeSpec) {
				spec.Capabilities["tools"] = "read_file"
			},
		}
	})

	id := env.createTaskOK(taskBody(`{"tools":"run_tests"}`, 3, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	env.waitSubmitted(rtA, 1, 3*time.Second)
	env.waitTask(id, 2*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	rtA.Close()
	if err := env.reg.Mark(context.Background(), "node-a", domain.NodeQuarantined, "simulated loss"); err != nil {
		t.Fatalf("Mark node-a: %v", err)
	}

	env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRetryWait || task.State == domain.TaskQueued
	})
	time.Sleep(80 * time.Millisecond)
	if migs, err := env.db.ListMigrations(context.Background(), domain.TaskID(id)); err != nil || len(migs) != 0 {
		t.Fatalf("incapable target produced migrations=%+v err=%v", migs, err)
	}
	if got := len(rtB.SubmittedTurns()); got != 0 {
		t.Fatalf("incapable target received %d turns, want 0", got)
	}
	if got := len(rtB.CreateSessionRequests()); got != 0 {
		t.Fatalf("incapable target created %d sessions, want 0", got)
	}
	task := env.storeTask(id)
	if task.State == domain.TaskSucceeded || task.State == domain.TaskFailed || task.State == domain.TaskAwaitingHuman {
		t.Fatalf("task state with no capable target = %s", task.State)
	}
}

// TestE2EAutoMigrationIgnoresOldNodeRecovery verifies that once an attempt is
// handed off, a still-running/old turn on the source node that later reports a
// result cannot overwrite the migrated task, and the source node returning to
// healthy does not create another migration.
func TestE2EAutoMigrationIgnoresOldNodeRecovery(t *testing.T) {
	rtA := testutil.NewFakeRuntime(t)
	rtB := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{
		"node-a": rtA, "node-b": rtB,
	}, func(o *envOptions) {
		o.nodeWeights = map[domain.NodeID]float64{"node-a": 10, "node-b": 1}
		o.retryBase = 2 * time.Millisecond
		// Under concurrent load failover can queue behind other goroutines;
		// keep a configurable, generous ceiling so real failures still fail.
		o.waitTimeout = 5 * time.Second
	})

	id := env.createTaskOK(taskBody("", 3, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	old := env.waitSubmitted(rtA, 1, env.waitTimeout)[0]
	env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	// Isolate node-a without closing its runtime: its dispatcher stays
	// subscribed to the old turn, while the scheduler hands the task to node-b.
	if err := env.reg.Mark(context.Background(), "node-a", domain.NodeQuarantined, "isolated"); err != nil {
		t.Fatalf("Mark node-a: %v", err)
	}
	submitted := env.waitSubmitted(rtB, 1, env.waitTimeout)[0]
	testutil.Eventually(t, env.waitTimeout, func() bool {
		migs, err := env.db.ListMigrations(context.Background(), domain.TaskID(id))
		return err == nil && len(migs) == 1 && migs[0].State == domain.MigrationCompleted
	})
	env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskRunning && task.Attempts == 2 &&
			task.AssignedNode != nil && *task.AssignedNode == "node-b"
	})

	// Old node recovers and its stale attempt reports success.
	if err := env.reg.Mark(context.Background(), "node-a", domain.NodePending, "recovered"); err != nil {
		t.Fatalf("resume node-a: %v", err)
	}
	if err := env.reg.Heartbeat(context.Background(), registry.Heartbeat{
		NodeID: "node-a", Status: domain.NodeHealthy, At: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("heartbeat node-a: %v", err)
	}
	if !rtA.CompleteTurn(old.SessionID, old.Turn.ID, "completed", "stop", "", "", "stale old result") {
		t.Fatal("CompleteTurn on node-a failed")
	}
	time.Sleep(80 * time.Millisecond)
	task := env.storeTask(id)
	if task.State != domain.TaskRunning || task.Attempts != 2 || task.Result != nil ||
		task.AssignedNode == nil || *task.AssignedNode != "node-b" {
		t.Fatalf("task after stale old report = %+v", task)
	}
	attempts := env.attempts(id)
	if len(attempts) != 2 || attempts[0].State != domain.AttemptLost || attempts[1].State != domain.AttemptRunning {
		t.Fatalf("attempts after stale old report = %+v", attempts)
	}
	if migs, err := env.db.ListMigrations(context.Background(), domain.TaskID(id)); err != nil || len(migs) != 1 {
		t.Fatalf("migrations after old node recovery = %+v err=%v", migs, err)
	}

	if !rtB.CompleteTurn(submitted.SessionID, submitted.Turn.ID, "completed", "stop", "", "", "new result on node-b") {
		t.Fatal("CompleteTurn on node-b failed")
	}
	task = env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Result == nil || task.Result.Summary != "new result on node-b" || task.Result.Attempt != 2 {
		t.Fatalf("final task result = %+v", task.Result)
	}
}

func containsString(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}

func hasAuditAction(events []audit.Event, want string) bool {
	for _, ev := range events {
		if ev.Action == want {
			return true
		}
	}
	return false
}
