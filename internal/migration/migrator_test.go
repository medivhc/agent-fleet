package migration

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/id"
	"github.com/medivhc/agent-fleet/internal/runtime"
	"github.com/medivhc/agent-fleet/internal/runtime/agentruntime"
	"github.com/medivhc/agent-fleet/internal/store"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

type testFactory struct {
	endpoints map[domain.NodeID]string
}

func (f testFactory) ForNode(_ context.Context, n domain.Node) (runtime.RuntimeClient, error) {
	ep := n.Endpoint
	if v := f.endpoints[n.ID]; v != "" {
		ep = v
	}
	return agentruntime.New(agentruntime.Options{
		BaseURL:    ep,
		HTTPClient: &http.Client{Timeout: 2 * time.Second},
	})
}

func openMigDB(t *testing.T) *store.DB {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "mig.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func addNode(t *testing.T, db *store.DB, id domain.NodeID, endpoint string, status domain.NodeStatus, caps, labels map[string]string) domain.Node {
	t.Helper()
	now := time.Now().UTC()
	n := domain.Node{
		ID: id, Endpoint: endpoint, Status: status,
		Capabilities: caps, Labels: labels,
		MaxConcurrent: 4, Weight: 1, RegisteredAt: now, UpdatedAt: now, LastHeartbeat: now,
	}
	if err := db.UpsertNode(context.Background(), n); err != nil {
		t.Fatalf("UpsertNode %s: %v", id, err)
	}
	return n
}

func addTask(t *testing.T, db *store.DB, id domain.TaskID, meta map[string]string, req map[string]string, running bool) domain.Task {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC()
	task := domain.Task{
		ID: id, RootID: id, Issuer: "tester", Source: "api",
		Goal: "fix the login endpoint", Acceptance: "tests pass",
		Capabilities: domain.CapabilityRequest{Required: req},
		Priority:     1, State: domain.TaskQueued, MaxAttempts: 3,
		Timeout: 30 * time.Minute, ResultFormat: "text", Aggregation: "none",
		Metadata: meta, CreatedAt: now, UpdatedAt: now, Version: 1,
	}
	if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	task, err := db.GetTask(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if running {
		task = advanceToRunning(t, db, task)
	}
	return task
}

func advanceToRunning(t *testing.T, db *store.DB, task domain.Task) domain.Task {
	t.Helper()
	steps := []struct {
		to    domain.TaskState
		event string
	}{
		{domain.TaskScheduled, domain.EventTaskRouted},
		{domain.TaskDispatching, domain.EventTaskDispatched},
		{domain.TaskRunning, domain.EventTaskRunning},
	}
	ctx := context.Background()
	for _, step := range steps {
		next, err := db.UpdateTaskWithEvent(ctx, task.ID, task.Version, func(t *domain.Task) error {
			t.State = step.to
			return nil
		}, domain.TaskEvent{Type: step.event})
		if err != nil {
			t.Fatalf("transition %s -> %s: %v", task.State, step.to, err)
		}
		task = next
	}
	return task
}

func addAttempt(t *testing.T, db *store.DB, taskID domain.TaskID, id domain.AttemptID, number int, node domain.NodeID, state domain.AttemptState, session, turn string) domain.Attempt {
	t.Helper()
	now := time.Now().UTC()
	a := domain.Attempt{
		ID: id, TaskID: taskID, Number: number, NodeID: node, State: state,
		IdempotencyKey:   string(taskID) + ":1",
		RuntimeSessionID: session, RuntimeTurnID: turn,
		DispatchAt: &now, StartedAt: &now, CreatedAt: now, UpdatedAt: now,
	}
	if err := db.CreateAttempt(context.Background(), a); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	// Point the task at the attempt's runtime session like the dispatcher does.
	nodeID := node
	_, err := db.UpdateTaskWithEvent(context.Background(), taskID, mustTask(t, db, taskID).Version, func(task *domain.Task) error {
		task.AssignedNode = &nodeID
		task.RuntimeSessionID = session
		task.RuntimeTurnID = turn
		task.Attempts = number
		return nil
	}, domain.TaskEvent{Type: domain.EventTaskDispatched})
	if err != nil {
		t.Fatalf("attach attempt to task: %v", err)
	}
	return a
}

func mustTask(t *testing.T, db *store.DB, id domain.TaskID) domain.Task {
	t.Helper()
	task, err := db.GetTask(context.Background(), id)
	if err != nil {
		t.Fatalf("GetTask %s: %v", id, err)
	}
	return task
}

func TestPlanValidation(t *testing.T) {
	ctx := context.Background()
	db := openMigDB(t)
	fakeOld := testutil.NewFakeRuntime(t)
	fakeNew := testutil.NewFakeRuntime(t)
	from := addNode(t, db, "node-a", fakeOld.URL(), domain.NodeHealthy, map[string]string{"os": "linux"}, map[string]string{"workspace": "/ws/a"})
	to := addNode(t, db, "node-b", fakeNew.URL(), domain.NodeHealthy, map[string]string{"os": "linux", "models": "gpt-x,gpt-y"}, map[string]string{"workspace": "/ws/b"})
	offline := addNode(t, db, "node-c", "http://node-c.invalid", domain.NodeOffline, map[string]string{"os": "linux"}, nil)
	mig := New(db, testFactory{}, Options{IDs: id.New()})

	task := addTask(t, db, "tsk_plan", nil, map[string]string{"os": "linux"}, false)
	addAttempt(t, db, task.ID, "att_1", 1, "node-a", domain.AttemptRunning, "ses_1", "trn_1")
	task = mustTask(t, db, task.ID)

	plan, err := mig.Plan(ctx, task, from, to)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if plan.Mode != domain.MigrationLogical || plan.From != "node-a" || plan.To != "node-b" {
		t.Fatalf("plan = %+v", plan)
	}
	if plan.AttemptID != "att_1" || plan.AttemptNo != 1 || plan.Session != "ses_1" || plan.Turn != "trn_1" {
		t.Fatalf("plan attempt/session = %+v", plan)
	}
	if !strings.HasPrefix(string(plan.MigrationID), domain.PrefixMigrate) {
		t.Fatalf("migration id = %q", plan.MigrationID)
	}

	if _, err := mig.Plan(ctx, task, from, from); !errors.Is(err, ErrSameNode) {
		t.Fatalf("same node err = %v", err)
	}
	if _, err := mig.Plan(ctx, task, from, offline); !errors.Is(err, ErrTargetUnhealthy) {
		t.Fatalf("unhealthy err = %v", err)
	}
	noGPU := task
	noGPU.Capabilities.Required = map[string]string{"gpu": "yes"}
	if _, err := mig.Plan(ctx, noGPU, from, to); !errors.Is(err, ErrCapabilityMismatch) {
		t.Fatalf("capability err = %v", err)
	}
	badModel := task
	badModel.Metadata = map[string]string{"model": "gpt-z"}
	if _, err := mig.Plan(ctx, badModel, from, to); !errors.Is(err, ErrCapabilityMismatch) {
		t.Fatalf("model capability err = %v", err)
	}
	never := task
	never.Metadata = map[string]string{"migration": "never"}
	if _, err := mig.Plan(ctx, never, from, to); !errors.Is(err, ErrMigrationDisabled) {
		t.Fatalf("never err = %v", err)
	}
	done := task
	done.State = domain.TaskSucceeded
	if _, err := mig.Plan(ctx, done, from, to); !errors.Is(err, domain.ErrInvalidTransition) {
		t.Fatalf("terminal task err = %v", err)
	}
	awaiting := task
	awaiting.State = domain.TaskAwaitingHuman
	if _, err := mig.Plan(ctx, awaiting, from, to); !errors.Is(err, domain.ErrInvalidTransition) {
		t.Fatalf("awaiting_human err = %v", err)
	}
	noAttempt := addTask(t, db, "tsk_no_att", nil, nil, false)
	if _, err := mig.Plan(ctx, noAttempt, from, to); !errors.Is(err, ErrNoAttempt) {
		t.Fatalf("no attempt err = %v", err)
	}
	failedAttemptTask := addTask(t, db, "tsk_failed", nil, nil, false)
	addAttempt(t, db, failedAttemptTask.ID, "att_f", 1, "node-a", domain.AttemptFailed, "ses_f", "trn_f")
	failedAttemptTask = mustTask(t, db, failedAttemptTask.ID)
	if _, err := mig.Plan(ctx, failedAttemptTask, from, to); !errors.Is(err, domain.ErrInvalidTransition) {
		t.Fatalf("failed attempt err = %v", err)
	}
}

func TestExecuteLogicalHandoffAndReplay(t *testing.T) {
	ctx := context.Background()
	db := openMigDB(t)
	fakeOld := testutil.NewFakeRuntime(t)
	fakeNew := testutil.NewFakeRuntime(t)
	fakeOld.SeedSession("ses_old", runtime.Session{
		Provider: "openai", Model: "gpt-x", Workspace: "/ws/old",
	}, runtime.Message{Seq: 1, Role: "system", Content: "SECRET_SYSTEM_PROMPT"},
		runtime.Message{Seq: 2, Role: "user", Content: "please fix login"},
		runtime.Message{Seq: 3, Role: "assistant", Content: "looking at handler"},
	)
	from := addNode(t, db, "node-a", fakeOld.URL(), domain.NodeHealthy, map[string]string{"os": "linux"}, map[string]string{"workspace": "/ws/a"})
	to := addNode(t, db, "node-b", fakeNew.URL(), domain.NodeHealthy, map[string]string{"os": "linux", "models": "gpt-x"}, map[string]string{"workspace": "/ws/b"})
	mig := New(db, testFactory{}, Options{IDs: id.New()})
	task := addTask(t, db, "tsk_exec", nil, map[string]string{"os": "linux"}, false)
	addAttempt(t, db, task.ID, "att_1", 1, "node-a", domain.AttemptRunning, "ses_old", "trn_old")
	task = mustTask(t, db, task.ID)

	plan, err := mig.Plan(ctx, task, from, to)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	res, err := mig.Execute(ctx, plan)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.MigrationID != plan.MigrationID || res.NewAttemptNo != 2 || res.NewAttemptID == "" ||
		res.NewSessionID == "" || res.NewTurnID == "" || res.Mode != domain.MigrationLogical ||
		res.WorkspaceMoved || res.Reused {
		t.Fatalf("result = %+v", res)
	}

	// Old node was reachable: transcript extracted and old turn cancelled.
	if fakeOld.CancelCalls() != 1 {
		t.Fatalf("old cancel calls = %d", fakeOld.CancelCalls())
	}
	// Target got a new session with provider/model/workspace and one handoff turn.
	created := fakeNew.CreateSessionRequests()
	if len(created) != 1 {
		t.Fatalf("create requests = %+v", created)
	}
	if created[0].Provider != "openai" || created[0].Model != "gpt-x" || created[0].Workspace != "/ws/b" {
		t.Fatalf("create request = %+v", created[0])
	}
	if created[0].Metadata["task_id"] != "tsk_exec" || created[0].Metadata["migration_id"] != string(plan.MigrationID) {
		t.Fatalf("create metadata = %+v", created[0].Metadata)
	}
	turns := fakeNew.SubmittedTurns()
	if len(turns) != 1 {
		t.Fatalf("submitted turns = %+v", turns)
	}
	gotTurn := turns[0]
	if gotTurn.IdempotencyKey != "tsk_exec:2:migrate" {
		t.Fatalf("idempotency key = %q", gotTurn.IdempotencyKey)
	}
	for _, want := range []string{
		"fix the login endpoint", "tests pass", "please fix login", "looking at handler",
		"不要重复已完成的副作用", "node-a", "node-b",
	} {
		if !strings.Contains(gotTurn.Input, want) {
			t.Fatalf("handoff prompt missing %q:\n%s", want, gotTurn.Input)
		}
	}
	if strings.Contains(gotTurn.Input, "SECRET_SYSTEM_PROMPT") {
		t.Fatalf("system prompt leaked into handoff:\n%s", gotTurn.Input)
	}

	// Task switched atomically; old attempt lost; new attempt running.
	after := mustTask(t, db, task.ID)
	if after.State != domain.TaskRunning || after.Attempts != 2 ||
		after.RuntimeSessionID != res.NewSessionID || after.RuntimeTurnID != res.NewTurnID ||
		after.AssignedNode == nil || *after.AssignedNode != "node-b" {
		t.Fatalf("task after execute = %+v", after)
	}
	if after.Metadata["migrated_from"] != "node-a" || after.Metadata["migrated_at"] == "" {
		t.Fatalf("task metadata = %+v", after.Metadata)
	}
	oldAtt, err := db.GetAttempt(ctx, "att_1")
	if err != nil {
		t.Fatal(err)
	}
	if oldAtt.State != domain.AttemptLost {
		t.Fatalf("old attempt = %+v", oldAtt)
	}
	newAtts, err := db.ListAttempts(ctx, task.ID)
	if err != nil || len(newAtts) != 2 {
		t.Fatalf("attempts = %+v err=%v", newAtts, err)
	}
	newAtt := newAtts[1]
	if newAtt.ID != res.NewAttemptID || newAtt.Number != 2 || newAtt.NodeID != "node-b" ||
		newAtt.State != domain.AttemptRunning || newAtt.RuntimeSessionID != res.NewSessionID ||
		newAtt.RuntimeTurnID != res.NewTurnID {
		t.Fatalf("new attempt = %+v", newAtt)
	}

	migs, err := db.ListMigrations(ctx, task.ID)
	if err != nil || len(migs) != 1 {
		t.Fatalf("migrations = %+v err=%v", migs, err)
	}
	if migs[0].State != domain.MigrationCompleted || migs[0].AttemptID == nil || *migs[0].AttemptID != "att_1" {
		t.Fatalf("migration = %+v", migs[0])
	}
	if !strings.HasPrefix(migs[0].BundleRef, "logical:handoff:") {
		t.Fatalf("bundle ref = %q", migs[0].BundleRef)
	}

	events, _, err := db.ListTaskEvents(ctx, task.ID, 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	var types []string
	for _, ev := range events {
		types = append(types, ev.Type)
	}
	joined := strings.Join(types, ",")
	if !strings.Contains(joined, domain.EventTaskMigrating) || !strings.Contains(joined, domain.EventTaskMigrated) {
		t.Fatalf("events = %v", types)
	}
	if events[len(events)-1].Type != domain.EventTaskMigrated {
		t.Fatalf("last event = %s", events[len(events)-1].Type)
	}

	// Replaying the same plan is idempotent: no second session or migration.
	res2, err := mig.Execute(ctx, plan)
	if err != nil {
		t.Fatalf("replay Execute: %v", err)
	}
	if !res2.Reused || res2.MigrationID != res.MigrationID ||
		res2.NewSessionID != res.NewSessionID || res2.NewAttemptID != res.NewAttemptID ||
		res2.NewAttemptNo != 2 {
		t.Fatalf("replay result = %+v", res2)
	}
	if n := len(fakeNew.CreateSessionRequests()); n != 1 {
		t.Fatalf("replay created %d sessions", n)
	}
	migs, err = db.ListMigrations(ctx, task.ID)
	if err != nil || len(migs) != 1 {
		t.Fatalf("migrations after replay = %+v err=%v", migs, err)
	}
}

func TestExecuteSummaryIsBounded(t *testing.T) {
	ctx := context.Background()
	db := openMigDB(t)
	fakeOld := testutil.NewFakeRuntime(t)
	fakeNew := testutil.NewFakeRuntime(t)
	big := strings.Repeat("x", 120<<10)
	msgs := []runtime.Message{{Seq: 1, Role: "system", Content: "SECRET_SYSTEM_PROMPT"}}
	for i := 0; i < 4; i++ {
		msgs = append(msgs, runtime.Message{
			Seq: int64(i + 2), Role: "assistant",
			Content: big + "-tail-" + string(rune('a'+i)),
		})
	}
	fakeOld.SeedSession("ses_old", runtime.Session{Provider: "openai", Model: "gpt-x"}, msgs...)
	from := addNode(t, db, "node-a", fakeOld.URL(), domain.NodeHealthy, map[string]string{"os": "linux"}, nil)
	to := addNode(t, db, "node-b", fakeNew.URL(), domain.NodeHealthy, map[string]string{"os": "linux", "models": "gpt-x"}, map[string]string{"workspace": "/ws/b"})

	mig := New(db, testFactory{}, Options{IDs: id.New()})
	task := addTask(t, db, "tsk_big", nil, map[string]string{"os": "linux"}, false)
	addAttempt(t, db, task.ID, "att_1", 1, "node-a", domain.AttemptRunning, "ses_old", "trn_old")
	task = mustTask(t, db, task.ID)
	plan, err := mig.Plan(ctx, task, from, to)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mig.Execute(ctx, plan); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	turns := fakeNew.SubmittedTurns()
	if len(turns) != 1 {
		t.Fatalf("turns = %d", len(turns))
	}
	input := turns[0].Input
	if len(input) > maxSummaryBytes {
		t.Fatalf("handoff prompt %d bytes, want <= %d", len(input), maxSummaryBytes)
	}
	if !strings.Contains(input, "-tail-d") && !strings.Contains(input, "-tail-c") {
		t.Fatalf("handoff prompt missing recent tail")
	}
	if strings.Contains(input, "SECRET_SYSTEM_PROMPT") {
		t.Fatal("system prompt leaked")
	}
	migs, _ := db.ListMigrations(ctx, task.ID)
	if len(migs) != 1 || !strings.Contains(migs[0].BundleRef, "elided=") {
		t.Fatalf("bundle ref = %+v", migs)
	}
}

func TestExecuteDegradesWhenOldNodeUnreachable(t *testing.T) {
	ctx := context.Background()
	db := openMigDB(t)
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()
	fakeNew := testutil.NewFakeRuntime(t)
	from := addNode(t, db, "node-a", deadURL, domain.NodeOffline, map[string]string{"os": "linux"}, nil)
	to := addNode(t, db, "node-b", fakeNew.URL(), domain.NodeHealthy, map[string]string{"os": "linux", "models": "gpt-x"}, map[string]string{"workspace": "/ws/b"})

	mig := New(db, testFactory{}, Options{IDs: id.New()})
	task := addTask(t, db, "tsk_dead", nil, map[string]string{"os": "linux"}, false)
	addAttempt(t, db, task.ID, "att_1", 1, "node-a", domain.AttemptRunning, "ses_old", "trn_old")
	task = mustTask(t, db, task.ID)

	// Plan only requires the target healthy; an offline source is exactly the
	// manual handoff case.
	plan, err := mig.Plan(ctx, task, from, to)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	res, err := mig.Execute(ctx, plan)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.NewSessionID == "" {
		t.Fatal("missing new session")
	}
	turns := fakeNew.SubmittedTurns()
	if len(turns) != 1 {
		t.Fatalf("turns = %d", len(turns))
	}
	if !strings.Contains(turns[0].Input, "原节点不可达") || !strings.Contains(turns[0].Input, "fix the login endpoint") {
		t.Fatalf("degraded prompt = %s", turns[0].Input)
	}
	migs, _ := db.ListMigrations(ctx, task.ID)
	if len(migs) != 1 || !strings.Contains(migs[0].BundleRef, "old-unreachable") {
		t.Fatalf("migration = %+v", migs)
	}
}

func TestExecuteFailureRecordsFailedAndRetryResumes(t *testing.T) {
	ctx := context.Background()
	db := openMigDB(t)
	fakeOld := testutil.NewFakeRuntime(t)
	fakeNew := testutil.NewFakeRuntime(t)
	fakeNew.SetFailCreateSession(true)
	from := addNode(t, db, "node-a", fakeOld.URL(), domain.NodeHealthy, map[string]string{"os": "linux"}, nil)
	to := addNode(t, db, "node-b", fakeNew.URL(), domain.NodeHealthy, map[string]string{"os": "linux", "models": "gpt-x"}, map[string]string{"workspace": "/ws/b"})

	mig := New(db, testFactory{}, Options{IDs: id.New()})
	task := addTask(t, db, "tsk_fail", nil, map[string]string{"os": "linux"}, false)
	addAttempt(t, db, task.ID, "att_1", 1, "node-a", domain.AttemptRunning, "ses_old", "trn_old")
	task = mustTask(t, db, task.ID)
	plan, err := mig.Plan(ctx, task, from, to)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mig.Execute(ctx, plan); err == nil {
		t.Fatal("Execute should fail when target create session fails")
	}
	migs, err := db.ListMigrations(ctx, task.ID)
	if err != nil || len(migs) != 1 {
		t.Fatalf("migrations = %+v err=%v", migs, err)
	}
	if migs[0].State != domain.MigrationFailed || migs[0].LastError == "" {
		t.Fatalf("failed migration = %+v", migs[0])
	}
	// Nothing on the task or old attempt was committed.
	after := mustTask(t, db, task.ID)
	if after.AssignedNode == nil || *after.AssignedNode != "node-a" || after.RuntimeSessionID != "ses_old" {
		t.Fatalf("task mutated on failure: %+v", after)
	}
	if a, _ := db.GetAttempt(ctx, "att_1"); a.State != domain.AttemptRunning {
		t.Fatalf("old attempt mutated on failure: %+v", a)
	}

	// Clearing the target fault and retrying the same plan resumes the failed
	// migration row instead of creating a duplicate.
	fakeNew.SetFailCreateSession(false)
	res, err := mig.Execute(ctx, plan)
	if err != nil {
		t.Fatalf("retry Execute: %v", err)
	}
	if res.MigrationID != plan.MigrationID {
		t.Fatalf("retry migration id = %s, want %s", res.MigrationID, plan.MigrationID)
	}
	migs, err = db.ListMigrations(ctx, task.ID)
	if err != nil || len(migs) != 1 {
		t.Fatalf("migrations after retry = %+v err=%v", migs, err)
	}
	if migs[0].State != domain.MigrationCompleted || migs[0].LastError != "" {
		t.Fatalf("resumed migration = %+v", migs[0])
	}
	if n := len(fakeNew.CreateSessionRequests()); n != 1 {
		t.Fatalf("create requests = %d", n)
	}
}

func TestExecuteRejectsUnhealthyTargetAndFailedTurn(t *testing.T) {
	ctx := context.Background()
	db := openMigDB(t)
	fakeOld := testutil.NewFakeRuntime(t)
	fakeNew := testutil.NewFakeRuntime(t)
	from := addNode(t, db, "node-a", fakeOld.URL(), domain.NodeHealthy, map[string]string{"os": "linux"}, nil)
	to := addNode(t, db, "node-b", fakeNew.URL(), domain.NodeHealthy, map[string]string{"os": "linux", "models": "gpt-x"}, map[string]string{"workspace": "/ws/b"})

	mig := New(db, testFactory{}, Options{IDs: id.New()})
	task := addTask(t, db, "tsk_guard", nil, map[string]string{"os": "linux"}, false)
	addAttempt(t, db, task.ID, "att_1", 1, "node-a", domain.AttemptRunning, "ses_old", "trn_old")
	task = mustTask(t, db, task.ID)
	plan, err := mig.Plan(ctx, task, from, to)
	if err != nil {
		t.Fatal(err)
	}

	// Target becomes unhealthy between plan and execute.
	if err := db.UpdateNodeHealth(ctx, "node-b", domain.NodeHealth{Status: domain.NodeOffline, At: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	if _, err := mig.Execute(ctx, plan); !errors.Is(err, ErrTargetUnhealthy) {
		t.Fatalf("unhealthy err = %v", err)
	}
	migs, _ := db.ListMigrations(ctx, task.ID)
	if len(migs) != 0 {
		t.Fatalf("no migration row should be created for validation failure: %+v", migs)
	}

	// Bring the target back but make the handoff turn end failed.
	if err := db.UpdateNodeHealth(ctx, "node-b", domain.NodeHealth{Status: domain.NodeHealthy, At: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	fakeNew.SetTurnStatus("failed")
	plan2, err := mig.Plan(ctx, task, from, to)
	if err != nil {
		t.Fatalf("Plan2: %v", err)
	}
	if _, err := mig.Execute(ctx, plan2); err == nil {
		t.Fatal("Execute should fail when the handoff turn ends failed")
	}
	migs, _ = db.ListMigrations(ctx, task.ID)
	if len(migs) != 1 || migs[0].State != domain.MigrationFailed {
		t.Fatalf("migrations = %+v", migs)
	}
	// Old attempt must stay running/attached because commit never happened.
	if a, _ := db.GetAttempt(ctx, "att_1"); a.State != domain.AttemptRunning {
		t.Fatalf("old attempt = %+v", a)
	}
	if task := mustTask(t, db, task.ID); task.RuntimeSessionID != "ses_old" {
		t.Fatalf("task session changed after failed verify: %+v", task)
	}
}

func TestExecutePhysicalHandoff(t *testing.T) {
	ctx := context.Background()
	db := openMigDB(t)
	fakeOld := testutil.NewFakeRuntime(t)
	fakeNew := testutil.NewFakeRuntime(t)
	fakeOld.SeedSession("ses_old", runtime.Session{
		Provider: "openai", Model: "gpt-x", Workspace: "/ws/old",
		Metadata: map[string]string{"task_id": "tsk_phys", "node_id": "node-a"},
	}, runtime.Message{Seq: 1, Role: "user", Content: "please fix login"},
		runtime.Message{Seq: 2, Role: "assistant", Content: "looking at handler"})
	from := addNode(t, db, "node-a", fakeOld.URL(), domain.NodeHealthy, map[string]string{"os": "linux"}, map[string]string{"workspace": "/ws/a"})
	to := addNode(t, db, "node-b", fakeNew.URL(), domain.NodeHealthy, map[string]string{"os": "linux", "models": "gpt-x"}, map[string]string{"workspace": "/ws/b"})
	mig := New(db, testFactory{}, Options{IDs: id.New(), Mode: domain.MigrationPhysical})
	task := addTask(t, db, "tsk_phys", nil, map[string]string{"os": "linux"}, false)
	addAttempt(t, db, task.ID, "att_1", 1, "node-a", domain.AttemptRunning, "ses_old", "trn_old")
	task = mustTask(t, db, task.ID)

	plan, err := mig.Plan(ctx, task, from, to)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if plan.Mode != domain.MigrationPhysical {
		t.Fatalf("plan mode = %s", plan.Mode)
	}
	res, err := mig.Execute(ctx, plan)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Mode != domain.MigrationPhysical || !strings.HasPrefix(res.NewSessionID, "ses_") ||
		res.NewTurnID == "" || res.WorkspaceMoved || res.NewAttemptNo != 2 {
		t.Fatalf("result = %+v", res)
	}
	if fakeOld.ExportCalls() != 1 || fakeOld.CancelCalls() != 1 {
		t.Fatalf("export/cancel = %d/%d", fakeOld.ExportCalls(), fakeOld.CancelCalls())
	}
	imported := fakeNew.ImportedSessions()
	if len(imported) != 1 || imported[0] != res.NewSessionID {
		t.Fatalf("imported = %v, result session = %s", imported, res.NewSessionID)
	}
	turns := fakeNew.SubmittedTurns()
	if len(turns) != 1 || turns[0].SessionID != res.NewSessionID ||
		turns[0].IdempotencyKey != "tsk_phys:2:migrate" {
		t.Fatalf("continuation turns = %+v", turns)
	}
	if !strings.Contains(turns[0].Input, "fix the login endpoint") || !strings.Contains(turns[0].Input, "物理迁移") {
		t.Fatalf("continuation prompt = %s", turns[0].Input)
	}

	after := mustTask(t, db, task.ID)
	if after.State != domain.TaskRunning || after.RuntimeSessionID != res.NewSessionID ||
		after.AssignedNode == nil || *after.AssignedNode != "node-b" {
		t.Fatalf("task after execute = %+v", after)
	}
	if after.Metadata["migration_mode"] != "physical" ||
		after.Metadata["migrated_session_from"] != "ses_old" ||
		after.Metadata["migrated_session_to"] != res.NewSessionID {
		t.Fatalf("task metadata = %+v", after.Metadata)
	}
	migs, err := db.ListMigrations(ctx, task.ID)
	if err != nil || len(migs) != 1 {
		t.Fatalf("migrations = %+v err=%v", migs, err)
	}
	if migs[0].Mode != domain.MigrationPhysical || migs[0].State != domain.MigrationCompleted ||
		!strings.HasPrefix(migs[0].BundleRef, "physical:session:ses_old->"+res.NewSessionID) {
		t.Fatalf("migration = %+v", migs[0])
	}
}

func TestExecutePhysicalFallsBackWhenRuntimeUnsupported(t *testing.T) {
	ctx := context.Background()
	db := openMigDB(t)
	fakeOld := testutil.NewFakeRuntime(t)
	fakeNew := testutil.NewFakeRuntime(t)
	fakeOld.SeedSession("ses_old", runtime.Session{Provider: "openai", Model: "gpt-x", Workspace: "/ws/old"},
		runtime.Message{Seq: 1, Role: "user", Content: "hello"})
	fakeOld.SetExportUnsupported(true)
	from := addNode(t, db, "node-a", fakeOld.URL(), domain.NodeHealthy, map[string]string{"os": "linux"}, nil)
	to := addNode(t, db, "node-b", fakeNew.URL(), domain.NodeHealthy, map[string]string{"os": "linux", "models": "gpt-x"}, map[string]string{"workspace": "/ws/b"})
	mig := New(db, testFactory{}, Options{IDs: id.New(), Mode: domain.MigrationPhysical})
	task := addTask(t, db, "tsk_fb", nil, map[string]string{"os": "linux"}, false)
	addAttempt(t, db, task.ID, "att_1", 1, "node-a", domain.AttemptRunning, "ses_old", "trn_old")
	task = mustTask(t, db, task.ID)

	plan, err := mig.Plan(ctx, task, from, to)
	if err != nil {
		t.Fatal(err)
	}
	res, err := mig.Execute(ctx, plan)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Mode != domain.MigrationLogical {
		t.Fatalf("fallback mode = %s", res.Mode)
	}
	if n := len(fakeNew.CreateSessionRequests()); n != 1 {
		t.Fatalf("logical fallback created %d sessions", n)
	}
	if n := len(fakeNew.ImportedSessions()); n != 0 {
		t.Fatalf("physical import happened despite fallback: %v", fakeNew.ImportedSessions())
	}
	migs, _ := db.ListMigrations(ctx, task.ID)
	if len(migs) != 1 || migs[0].Mode != domain.MigrationLogical || migs[0].State != domain.MigrationCompleted {
		t.Fatalf("migration = %+v", migs)
	}
}

func TestExecutePhysicalImportFailureRecordsFailed(t *testing.T) {
	ctx := context.Background()
	db := openMigDB(t)
	fakeOld := testutil.NewFakeRuntime(t)
	fakeNew := testutil.NewFakeRuntime(t)
	fakeOld.SeedSession("ses_old", runtime.Session{Provider: "openai", Model: "gpt-x", Workspace: "/ws/old"},
		runtime.Message{Seq: 1, Role: "user", Content: "hello"})
	fakeNew.SetFailImport(true)
	from := addNode(t, db, "node-a", fakeOld.URL(), domain.NodeHealthy, map[string]string{"os": "linux"}, nil)
	to := addNode(t, db, "node-b", fakeNew.URL(), domain.NodeHealthy, map[string]string{"os": "linux", "models": "gpt-x"}, map[string]string{"workspace": "/ws/b"})
	mig := New(db, testFactory{}, Options{IDs: id.New(), Mode: domain.MigrationPhysical})
	task := addTask(t, db, "tsk_impfail", nil, map[string]string{"os": "linux"}, false)
	addAttempt(t, db, task.ID, "att_1", 1, "node-a", domain.AttemptRunning, "ses_old", "trn_old")
	task = mustTask(t, db, task.ID)

	plan, err := mig.Plan(ctx, task, from, to)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mig.Execute(ctx, plan); err == nil {
		t.Fatal("Execute should fail when import fails")
	}
	migs, _ := db.ListMigrations(ctx, task.ID)
	if len(migs) != 1 || migs[0].State != domain.MigrationFailed || migs[0].Mode != domain.MigrationPhysical {
		t.Fatalf("migration = %+v", migs)
	}
	if !strings.HasPrefix(migs[0].BundleRef, "physical:export:ses_old") {
		t.Fatalf("bundle ref = %q", migs[0].BundleRef)
	}
	after := mustTask(t, db, task.ID)
	if after.RuntimeSessionID != "ses_old" || after.AssignedNode == nil || *after.AssignedNode != "node-a" {
		t.Fatalf("task mutated on failure: %+v", after)
	}
}

func TestPlanAndExecuteEnforceMinRuntimeVersion(t *testing.T) {
	ctx := context.Background()
	db := openMigDB(t)
	fakeOld := testutil.NewFakeRuntime(t)
	fakeNew := testutil.NewFakeRuntime(t)
	from := addNode(t, db, "node-a", fakeOld.URL(), domain.NodeHealthy, map[string]string{"os": "linux"}, nil)
	from.Version = "1.0.0"
	from.LastHeartbeat = time.Now().UTC()
	from.UpdatedAt = from.LastHeartbeat
	if err := db.UpsertNode(ctx, from); err != nil {
		t.Fatal(err)
	}
	to := addNode(t, db, "node-b", fakeNew.URL(), domain.NodeHealthy, map[string]string{"os": "linux"}, nil)
	to.Version = "0.8.0"
	to.LastHeartbeat = time.Now().UTC()
	to.UpdatedAt = to.LastHeartbeat
	if err := db.UpsertNode(ctx, to); err != nil {
		t.Fatal(err)
	}
	mig := New(db, testFactory{}, Options{IDs: id.New()})
	addTask(t, db, "tsk_ver", nil, map[string]string{"os": "linux"}, false)
	addAttempt(t, db, "tsk_ver", "att_1", 1, "node-a", domain.AttemptRunning, "ses_1", "trn_1")
	task := mustTask(t, db, "tsk_ver")
	task.MinRuntimeVersion = "0.9.0"
	if err := db.UpdateTask(ctx, task.ID, task.Version, func(tt *domain.Task) error {
		tt.MinRuntimeVersion = "0.9.0"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	task = mustTask(t, db, task.ID)

	if _, err := mig.Plan(ctx, task, from, to); !errors.Is(err, ErrVersionMismatch) {
		t.Fatalf("Plan err = %v, want ErrVersionMismatch", err)
	}
	// Raising the target version to the exact floor makes Plan succeed.
	to.Version = "0.9.0"
	if err := db.UpsertNode(ctx, to); err != nil {
		t.Fatal(err)
	}
	plan, err := mig.Plan(ctx, task, from, to)
	if err != nil {
		t.Fatalf("Plan with matching version: %v", err)
	}
	// Execute re-checks the target after reloading it from the store.
	if err := db.UpsertNode(ctx, from); err != nil {
		t.Fatal(err)
	}
	lower := to
	lower.Version = "0.8.5"
	if err := db.UpsertNode(ctx, lower); err != nil {
		t.Fatal(err)
	}
	if _, err := mig.Execute(ctx, plan); !errors.Is(err, ErrVersionMismatch) {
		t.Fatalf("Execute err = %v, want ErrVersionMismatch", err)
	}
}
