package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/registry"
	"github.com/medivhc/agent-fleet/internal/runtime"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// TestE2EHappyPathRoutingSSEAndResult covers DESIGN §14.4 steps 1–2: two nodes,
// capability routing, session/turn creation, task event/SSE order and result
// plus usage matching the runtime.
func TestE2EHappyPathRoutingSSEAndResult(t *testing.T) {
	rtA := testutil.NewFakeRuntime(t)
	rtB := testutil.NewFakeRuntime(t)
	runtimes := map[domain.NodeID]*testutil.FakeRuntime{
		"node-a": rtA,
		"node-b": rtB,
	}
	usageB := domain.Usage{PromptTokens: 11, CompletionTokens: 7, TotalTokens: 18, CostUSD: 0.25}
	rtB.SetUsage(usageB)
	env := newEnv(t, runtimes, func(o *envOptions) {
		o.nodeMut = map[domain.NodeID]func(*registry.NodeSpec){
			"node-a": func(spec *registry.NodeSpec) {
				// Only node-b can satisfy tools=run_tests.
				spec.Capabilities["tools"] = "read_file"
			},
			"node-b": func(spec *registry.NodeSpec) {
				spec.Capabilities["tools"] = "read_file,write_file,run_tests"
			},
		}
	})

	id := env.createTaskOK(taskBody(`{"tools":"run_tests"}`, 2, "5s", "text"), map[string]string{
		"Idempotency-Key": "happy-1",
		"X-Fleet-Issuer":  "ci",
	})

	submitted := env.waitSubmitted(rtB, 1, 3*time.Second)[0]
	if got := len(rtA.SubmittedTurns()); got != 0 {
		t.Fatalf("node-a received %d turns, want 0 (capability filter)", got)
	}
	wantKey := "fleet-" + id + "-attempt-1-turn"
	if submitted.IdempotencyKey != wantKey {
		t.Fatalf("turn idempotency key = %q, want %q", submitted.IdempotencyKey, wantKey)
	}
	if !strings.Contains(submitted.Input, "fix the login endpoint") ||
		!strings.Contains(submitted.Input, "tests pass") ||
		!strings.Contains(submitted.Input, "结果格式：text") {
		t.Fatalf("turn input missing task contract: %q", submitted.Input)
	}
	creates := rtB.CreateSessionRequests()
	if len(creates) != 1 {
		t.Fatalf("create session calls = %d, want 1", len(creates))
	}
	if creates[0].Provider == "" || creates[0].Model != "gpt-test" || creates[0].Workspace != "/workspace/e2e" {
		t.Fatalf("create session request = %+v", creates[0])
	}
	if creates[0].Metadata["source"] != "agent-fleet" ||
		creates[0].Metadata["fleet_task_id"] != id ||
		creates[0].Metadata["fleet_attempt"] != "1" ||
		creates[0].Metadata["fleet_issuer"] != "ci" {
		t.Fatalf("create session metadata = %+v", creates[0].Metadata)
	}

	finalText := "fixed the login endpoint\nall tests pass"
	if !rtB.CompleteTurn(submitted.SessionID, submitted.Turn.ID, "completed", "stop", "", "", finalText) {
		t.Fatalf("CompleteTurn: session/turn not found")
	}

	task := env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Result == nil {
		t.Fatal("succeeded task has nil result")
	}
	if task.Result.Summary != finalText {
		t.Fatalf("result summary = %q, want %q", task.Result.Summary, finalText)
	}
	var out map[string]string
	if err := json.Unmarshal(task.Result.Output, &out); err != nil || out["text"] != finalText {
		t.Fatalf("result output = %s (%v), want {\"text\":...}", task.Result.Output, err)
	}
	if task.Result.Usage != usageB || task.UsageWinning != usageB || task.UsageTotal != usageB {
		t.Fatalf("usage result=%+v winning=%+v total=%+v, want %+v",
			task.Result.Usage, task.UsageWinning, task.UsageTotal, usageB)
	}
	if task.Result.Attempt != 1 || task.Result.Runtime == nil ||
		task.Result.Runtime.NodeID != "node-b" ||
		task.Result.Runtime.SessionID != submitted.SessionID ||
		task.Result.Runtime.TurnID != submitted.Turn.ID {
		t.Fatalf("result runtime = %+v", task.Result.Runtime)
	}
	if task.AssignedNode == nil || *task.AssignedNode != "node-b" {
		t.Fatalf("assigned node = %v", task.AssignedNode)
	}
	if task.Attempts != 1 || task.MaxAttempts != 2 {
		t.Fatalf("attempts=%d max=%d", task.Attempts, task.MaxAttempts)
	}

	attempts := env.attempts(id)
	if len(attempts) != 1 {
		t.Fatalf("attempt rows = %d, want 1", len(attempts))
	}
	a := attempts[0]
	if a.State != domain.AttemptSucceeded || a.NodeID != "node-b" ||
		a.RuntimeSessionID != submitted.SessionID || a.RuntimeTurnID != submitted.Turn.ID ||
		a.Error != nil || a.Usage != usageB {
		t.Fatalf("attempt = %+v", a)
	}
	if sess, ok := rtB.Session(submitted.SessionID); !ok || sess.Status != "completed" {
		t.Fatalf("runtime session = %+v ok=%v, want completed", sess, ok)
	}

	detail := env.getTask(id)
	if detail.Task.State != domain.TaskSucceeded || detail.Task.RuntimeSessionID != submitted.SessionID ||
		detail.Task.RuntimeTurnID != submitted.Turn.ID || len(detail.Attempts) != 1 {
		t.Fatalf("task detail = %+v", detail)
	}
	if detail.Task.Result == nil || detail.Task.Result.Summary != finalText {
		t.Fatalf("task detail result = %+v", detail.Task.Result)
	}

	events, _, err := env.db.ListTaskEvents(context.Background(), domain.TaskID(id), 0, 200)
	if err != nil {
		t.Fatalf("ListTaskEvents: %v", err)
	}
	types := eventTypes(events)
	if !hasSubsequence(types,
		domain.EventTaskCreated, domain.EventTaskRouted, domain.EventTaskDispatched,
		domain.EventTaskRunning, domain.EventTaskSucceeded) {
		t.Fatalf("event order = %v", types)
	}
	for i, ev := range events {
		if ev.Seq != int64(i+1) {
			t.Fatalf("event seq gap at %d: %+v", i, ev)
		}
	}
	if events[len(events)-1].Type != domain.EventTaskSucceeded {
		t.Fatalf("last event = %q", events[len(events)-1].Type)
	}

	// Fleet SSE replays persisted events and closes on the terminal event.
	resp, err := http.Get(env.srv.URL + "/v1/tasks/" + id + "/events")
	if err != nil {
		t.Fatalf("GET events: %v", err)
	}
	raw := make([]byte, 0)
	buf := make([]byte, 4096)
	for {
		n, rerr := resp.Body.Read(buf)
		raw = append(raw, buf[:n]...)
		if rerr != nil {
			break
		}
	}
	_ = resp.Body.Close()
	stream := string(raw)
	order := []string{
		"event: task.created", "event: task.routed", "event: task.dispatched",
		"event: task.running", "event: task.succeeded",
	}
	last := -1
	for _, needle := range order {
		pos := strings.Index(stream, needle)
		if pos < 0 {
			t.Fatalf("SSE missing %q:\n%s", needle, stream)
		}
		if pos <= last {
			t.Fatalf("SSE out of order at %q:\n%s", needle, stream)
		}
		last = pos
	}
}

// TestE2EConcurrentIdempotency covers losing ten concurrent identical
// submissions collapsing into one task and one runtime turn.
func TestE2EConcurrentIdempotency(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})
	body := taskBody("", 2, "5s", "text")

	const workers = 10
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		statuses []int
		ids      = map[string]int{}
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, out := env.postTask(body, map[string]string{
				"Idempotency-Key": "same-key",
				"X-Fleet-Issuer":  "ci",
			})
			mu.Lock()
			statuses = append(statuses, status)
			if out.ID != "" {
				ids[out.ID]++
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	if len(ids) != 1 {
		t.Fatalf("created ids = %v, want exactly one", ids)
	}
	created, ok := 0, 0
	for _, st := range statuses {
		switch st {
		case http.StatusCreated:
			created++
		case http.StatusOK:
			ok++
		default:
			t.Fatalf("unexpected status in %v", statuses)
		}
	}
	if created != 1 || ok != workers-1 {
		t.Fatalf("statuses = %v (created=%d ok=%d)", statuses, created, ok)
	}
	var taskID string
	for id := range ids {
		taskID = id
	}

	submitted := env.waitSubmitted(rt, 1, 3*time.Second)
	if len(submitted) != 1 || len(rt.Sessions()) != 1 || len(rt.CreateSessionRequests()) != 1 {
		t.Fatalf("runtime duplicates: turns=%d sessions=%d creates=%d",
			len(submitted), len(rt.Sessions()), len(rt.CreateSessionRequests()))
	}

	status, raw := env.do(http.MethodPost, "/v1/tasks", `{"goal":"different body"}`, map[string]string{
		"Idempotency-Key": "same-key",
		"X-Fleet-Issuer":  "ci",
	})
	if status != http.StatusConflict || !strings.Contains(string(raw), "idempotency_conflict") {
		t.Fatalf("conflicting body status=%d body=%s", status, raw)
	}

	if !rt.CompleteTurn(submitted[0].SessionID, submitted[0].Turn.ID, "completed", "stop", "", "", "one result") {
		t.Fatal("CompleteTurn failed")
	}
	env.waitTask(taskID, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	tasks, _, err := env.db.ListTasks(context.Background(), domain.TaskFilter{Limit: 10})
	if err != nil || len(tasks) != 1 {
		t.Fatalf("stored tasks len=%d err=%v, want 1", len(tasks), err)
	}
	if len(rt.SubmittedTurns()) != 1 {
		t.Fatalf("submitted turns = %d, want 1", len(rt.SubmittedTurns()))
	}
	if len(env.attempts(taskID)) != 1 {
		t.Fatalf("attempt count = %d, want 1", len(env.attempts(taskID)))
	}
}

// TestE2ENodeFailureRetryToHealthyNode covers DESIGN §14.4 step 3: node loss
// marks the attempt lost, retry backoff promotes the task and it succeeds on
// another capable node without duplicating the first attempt.
func TestE2ENodeFailureRetryToHealthyNode(t *testing.T) {
	rtA := testutil.NewFakeRuntime(t)
	rtB := testutil.NewFakeRuntime(t)
	usageB := domain.Usage{PromptTokens: 9, CompletionTokens: 4, TotalTokens: 13, CostUSD: 0.09}
	rtB.SetUsage(usageB)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{
		"node-a": rtA, "node-b": rtB,
	}, func(o *envOptions) {
		o.nodeWeights = map[domain.NodeID]float64{"node-a": 10, "node-b": 1}
		o.retryBase = 2 * time.Millisecond
	})

	// Disable automatic migration so this test keeps covering the W-15
	// fallback path (attempt lost -> retry_wait -> fresh attempt on a healthy
	// node); W-18 automatic handoff is covered in auto_migration_test.go.
	body := strings.Replace(taskBody("", 3, "5s", "text"),
		`"metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}`,
		`"metadata": {"model": "gpt-test", "workspace": "/workspace/e2e", "migration": "never"}`, 1)
	id := env.createTaskOK(body, map[string]string{"X-Fleet-Issuer": "ci"})
	testutil.Eventually(t, 3*time.Second, func() bool {
		return len(rtA.SubmittedTurns()) > 0
	})
	env.waitTask(id, 2*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})

	// Simulate killing node-a: its HTTP endpoint disappears and the registry
	// no longer offers it as a candidate.
	rtA.Server.Close()
	if err := env.reg.Mark(context.Background(), "node-a", domain.NodeQuarantined, "simulated crash"); err != nil {
		t.Fatalf("Mark node-a: %v", err)
	}

	var second testutil.SubmittedTurn
	testutil.Eventually(t, 4*time.Second, func() bool {
		got := rtB.SubmittedTurns()
		if len(got) > 0 {
			second = got[0]
			return true
		}
		return false
	})
	if len(rtB.Sessions()) != 1 {
		t.Fatalf("node-b has %d sessions after retry, want 1", len(rtB.Sessions()))
	}
	if !rtB.CompleteTurn(second.SessionID, second.Turn.ID, "completed", "stop", "", "", "recovered on node-b") {
		t.Fatal("CompleteTurn on node-b failed")
	}

	task := env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Attempts != 2 || task.AssignedNode == nil || *task.AssignedNode != "node-b" {
		t.Fatalf("task attempts=%d assigned=%v", task.Attempts, task.AssignedNode)
	}
	if task.Result == nil || task.Result.Summary != "recovered on node-b" ||
		task.Result.Attempt != 2 || task.Result.Usage != usageB ||
		task.UsageWinning != usageB || task.UsageTotal != usageB {
		t.Fatalf("task result/usage = %+v total=%+v winning=%+v", task.Result, task.UsageTotal, task.UsageWinning)
	}
	attempts := env.attempts(id)
	if len(attempts) != 2 {
		t.Fatalf("attempts = %d, want 2", len(attempts))
	}
	if attempts[0].NodeID != "node-a" || attempts[0].State != domain.AttemptLost ||
		attempts[0].Error == nil || attempts[0].Error.Code != "node_unreachable" || !attempts[0].Error.Retryable {
		t.Fatalf("first attempt = %+v", attempts[0])
	}
	if attempts[1].NodeID != "node-b" || attempts[1].State != domain.AttemptSucceeded {
		t.Fatalf("second attempt = %+v", attempts[1])
	}
	events, _, err := env.db.ListTaskEvents(context.Background(), domain.TaskID(id), 0, 200)
	if err != nil {
		t.Fatalf("ListTaskEvents: %v", err)
	}
	types := eventTypes(events)
	if !hasSubsequence(types, domain.EventTaskRetry, domain.EventTaskQueued, domain.EventTaskRouted, domain.EventTaskSucceeded) {
		t.Fatalf("events = %v", types)
	}
	if len(rtA.SubmittedTurns()) != 1 {
		t.Fatalf("dead node received %d turns, want 1", len(rtA.SubmittedTurns()))
	}
	if migs, err := env.db.ListMigrations(context.Background(), domain.TaskID(id)); err != nil || len(migs) != 0 {
		t.Fatalf("migration=never produced migrations=%+v err=%v", migs, err)
	}
}

// TestE2ECancelParentChildCancelsRuntime covers §14.4 step 5: cancelling a
// parent cancels the child tree, marks active attempts lost and calls the
// runtime cancel endpoint for every active session.
func TestE2ECancelParentChildCancelsRuntime(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})

	parentBody := `{
	  "goal": "parent task",
	  "acceptance": "children pass",
	  "aggregation": "all_success",
	  "timeout": "5s",
	  "metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
	}`
	parentID := env.createTaskOK(parentBody, map[string]string{"X-Fleet-Issuer": "ci"})
	childBody := fmt.Sprintf(`{
	  "goal": "child task",
	  "parent_id": %q,
	  "timeout": "5s",
	  "metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
	}`, parentID)
	childID := env.createTaskOK(childBody, map[string]string{"X-Fleet-Issuer": "ci"})
	env.waitTask(parentID, 2*time.Second, func(task domain.Task) bool { return task.State == domain.TaskRunning })
	env.waitTask(childID, 2*time.Second, func(task domain.Task) bool { return task.State == domain.TaskRunning })
	env.waitSubmitted(rt, 2, 3*time.Second)

	status, raw := env.do(http.MethodPost, "/v1/tasks/"+parentID+"/cancel", "", map[string]string{
		"X-Fleet-Issuer": "operator",
	})
	if status != http.StatusAccepted || !strings.Contains(string(raw), `"cancelled_tasks":2`) {
		t.Fatalf("cancel status=%d body=%s", status, raw)
	}
	env.waitTask(parentID, 2*time.Second, func(task domain.Task) bool { return task.State == domain.TaskCancelled })
	env.waitTask(childID, 2*time.Second, func(task domain.Task) bool { return task.State == domain.TaskCancelled })
	testutil.Eventually(t, 2*time.Second, func() bool {
		return rt.CancelCalls() >= 2
	})
	for _, sess := range rt.Sessions() {
		if sess.Status != "cancelled" {
			t.Fatalf("runtime session %s status = %q, want cancelled", sess.ID, sess.Status)
		}
	}
	for _, id := range []string{parentID, childID} {
		for _, a := range env.attempts(id) {
			if !domain.IsTerminalAttemptState(a.State) {
				t.Fatalf("task %s left non-terminal attempt %+v", id, a)
			}
		}
		events, _, err := env.db.ListTaskEvents(context.Background(), domain.TaskID(id), 0, 200)
		if err != nil {
			t.Fatalf("ListTaskEvents %s: %v", id, err)
		}
		found := false
		for _, ev := range events {
			if ev.Type == domain.EventTaskCancelled {
				found = true
			}
		}
		if !found {
			t.Fatalf("task %s has no task.cancelled event: %v", id, eventTypes(events))
		}
	}
	// Cancelled tasks must never be retried or re-dispatched.
	time.Sleep(40 * time.Millisecond)
	if got := len(rt.SubmittedTurns()); got != 2 {
		t.Fatalf("submitted turns after cancel = %d, want 2", got)
	}
}

// TestE2ECrashRecoveryReconcilesRunningAttempt covers §14.4 step 6: the
// coordinator stops with a running turn persisted, restarts on the same DB,
// reconciles the existing turn and finishes without submitting a second turn.
func TestE2ECrashRecoveryReconcilesRunningAttempt(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	usage := domain.Usage{PromptTokens: 5, CompletionTokens: 6, TotalTokens: 11, CostUSD: 0.05}
	rt.SetUsage(usage)
	runtimes := map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}
	dbPath := filepath.Join(t.TempDir(), "coord.db")
	env1 := newEnv(t, runtimes, func(o *envOptions) { o.dbPath = dbPath })

	id := env1.createTaskOK(taskBody("", 2, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	env1.waitTask(id, 2*time.Second, func(task domain.Task) bool { return task.State == domain.TaskRunning })
	submitted := env1.waitSubmitted(rt, 1, 3*time.Second)[0]
	firstAttempts := env1.attempts(id)
	if len(firstAttempts) != 1 || firstAttempts[0].State != domain.AttemptRunning {
		t.Fatalf("attempts before crash = %+v", firstAttempts)
	}
	attemptID := firstAttempts[0].ID
	env1.close()

	env2 := newEnv(t, runtimes, func(o *envOptions) { o.dbPath = dbPath })
	// Still running after restart: the reconciler must not create a new turn.
	time.Sleep(40 * time.Millisecond)
	if len(rt.SubmittedTurns()) != 1 || len(rt.Sessions()) != 1 {
		t.Fatalf("restart duplicated runtime work: turns=%d sessions=%d",
			len(rt.SubmittedTurns()), len(rt.Sessions()))
	}
	if got := env2.storeTask(id).State; got != domain.TaskRunning {
		t.Fatalf("task state after restart = %s, want running", got)
	}

	if !rt.CompleteTurn(submitted.SessionID, submitted.Turn.ID, "completed", "stop", "", "", "result after restart") {
		t.Fatal("CompleteTurn failed")
	}
	task := env2.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Attempts != 1 || task.Result == nil || task.Result.Summary != "result after restart" ||
		task.Result.Usage != usage || task.Result.Runtime == nil ||
		task.Result.Runtime.TurnID != submitted.Turn.ID {
		t.Fatalf("recovered task = %+v result=%+v", task, task.Result)
	}
	attempts := env2.attempts(id)
	if len(attempts) != 1 || attempts[0].ID != attemptID || attempts[0].State != domain.AttemptSucceeded {
		t.Fatalf("attempts after recovery = %+v", attempts)
	}
	if len(rt.SubmittedTurns()) != 1 || len(rt.Sessions()) != 1 || len(rt.CreateSessionRequests()) != 1 {
		t.Fatalf("recovery duplicated runtime work: turns=%d sessions=%d creates=%d",
			len(rt.SubmittedTurns()), len(rt.Sessions()), len(rt.CreateSessionRequests()))
	}
}

// TestE2ERecoveryOfClaimedButUndispatchedAttempt covers a crash between the
// claim transaction and turn submission: the orphaned attempt becomes lost and
// the scheduler retries cleanly on a new attempt.
func TestE2ERecoveryOfClaimedButUndispatchedAttempt(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	runtimes := map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}
	dbPath := filepath.Join(t.TempDir(), "coord.db")
	env1 := newEnv(t, runtimes, func(o *envOptions) {
		o.dbPath = dbPath
		o.start = false
	})
	id := env1.createTaskOK(taskBody("", 3, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})

	now := time.Now().UTC()
	attempt := domain.Attempt{
		ID: "att_crashed", TaskID: domain.TaskID(id), Number: 1, NodeID: "node-a",
		State: domain.AttemptDispatching, IdempotencyKey: id + ":1",
		DispatchAt: &now, CreatedAt: now, UpdatedAt: now,
	}
	if _, err := env1.db.ClaimTask(context.Background(), domain.TaskID(id), "node-a",
		attempt, "crashed-coordinator", 30*time.Second, []byte(`{"node_id":"node-a"}`), now); err != nil {
		t.Fatalf("seed ClaimTask: %v", err)
	}
	env1.close()

	env2 := newEnv(t, runtimes, func(o *envOptions) { o.dbPath = dbPath })
	var submitted testutil.SubmittedTurn
	testutil.Eventually(t, 4*time.Second, func() bool {
		got := rt.SubmittedTurns()
		if len(got) > 0 {
			submitted = got[0]
			return true
		}
		return false
	})
	if !rt.CompleteTurn(submitted.SessionID, submitted.Turn.ID, "completed", "stop", "", "", "retried") {
		t.Fatal("CompleteTurn failed")
	}
	task := env2.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	attempts := env2.attempts(id)
	if len(attempts) != 2 || attempts[0].ID != "att_crashed" ||
		attempts[0].State != domain.AttemptLost || attempts[0].Error == nil ||
		attempts[0].Error.Code != "attempt_incomplete" || !attempts[0].Error.Retryable ||
		attempts[1].State != domain.AttemptSucceeded {
		t.Fatalf("attempts after incomplete-claim recovery = %+v", attempts)
	}
	if task.Attempts != 2 || task.Result == nil || task.Result.Summary != "retried" {
		t.Fatalf("task = %+v", task)
	}
	if len(rt.SubmittedTurns()) != 1 || len(rt.Sessions()) != 1 {
		t.Fatalf("incomplete-claim recovery submitted %d turns/%d sessions",
			len(rt.SubmittedTurns()), len(rt.Sessions()))
	}
}

// TestE2EProviderFailureRetriesThenSucceeds checks the turn failure matrix:
// a retryable provider error schedules attempt 2, which succeeds.
func TestE2EProviderFailureRetriesThenSucceeds(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.retryBase = 2 * time.Millisecond
	})
	id := env.createTaskOK(taskBody("", 3, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})

	first := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	if !rt.CompleteTurn(first.SessionID, first.Turn.ID, "failed", "error", "provider_overloaded", "upstream busy", "") {
		t.Fatal("CompleteTurn failed")
	}
	var second testutil.SubmittedTurn
	testutil.Eventually(t, 4*time.Second, func() bool {
		got := rt.SubmittedTurns()
		if len(got) >= 2 {
			second = got[1]
			return true
		}
		return false
	})
	if second.SessionID == first.SessionID || second.Turn.ID == first.Turn.ID {
		t.Fatalf("retry reused failed session/turn: first=%+v second=%+v", first, second)
	}
	if !rt.CompleteTurn(second.SessionID, second.Turn.ID, "completed", "stop", "", "", "second attempt worked") {
		t.Fatal("CompleteTurn second failed")
	}
	task := env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Result == nil || task.Result.Summary != "second attempt worked" || task.Result.Attempt != 2 {
		t.Fatalf("task result = %+v", task.Result)
	}
	attempts := env.attempts(id)
	if len(attempts) != 2 || attempts[0].State != domain.AttemptFailed ||
		attempts[0].Error == nil || attempts[0].Error.Code != "provider_overloaded" ||
		!attempts[0].Error.Retryable || attempts[1].State != domain.AttemptSucceeded {
		t.Fatalf("attempts = %+v", attempts)
	}
}

// TestE2EToolFailureIsNotRetried checks the non-retryable tool error class.
func TestE2EToolFailureIsNotRetried(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.retryBase = 2 * time.Millisecond
	})
	id := env.createTaskOK(taskBody("", 3, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	first := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	if !rt.CompleteTurn(first.SessionID, first.Turn.ID, "failed", "error", "tool_crashed", "tool failed", "") {
		t.Fatal("CompleteTurn failed")
	}
	task := env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskFailed
	})
	if task.LastError == nil || task.LastError.Code != "tool_crashed" || task.LastError.Retryable {
		t.Fatalf("task error = %+v", task.LastError)
	}
	if task.Attempts != 1 || len(env.attempts(id)) != 1 {
		t.Fatalf("non-retryable failure created extra attempts: %d", task.Attempts)
	}
	time.Sleep(30 * time.Millisecond)
	if len(rt.SubmittedTurns()) != 1 {
		t.Fatalf("submitted turns = %d, want 1", len(rt.SubmittedTurns()))
	}
}

// TestE2ETimeoutCancelsTurnAndFails covers the per-attempt timeout policy:
// cancel the runtime session, fail with task_timeout and do not retry.
func TestE2ETimeoutCancelsTurnAndFails(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.retryBase = 2 * time.Millisecond
	})
	id := env.createTaskOK(taskBody("", 2, "50ms", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	env.waitSubmitted(rt, 1, 2*time.Second)
	task := env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskFailed
	})
	if task.LastError == nil || task.LastError.Code != "task_timeout" || task.LastError.Retryable {
		t.Fatalf("task error = %+v", task.LastError)
	}
	if task.Attempts != 1 || len(env.attempts(id)) != 1 {
		t.Fatalf("timeout retried unexpectedly: attempts=%d", task.Attempts)
	}
	if rt.CancelCalls() == 0 {
		t.Fatal("timeout did not cancel runtime session")
	}
	for _, sess := range rt.Sessions() {
		if sess.Status != "cancelled" {
			t.Fatalf("session %s status = %q, want cancelled", sess.ID, sess.Status)
		}
	}
}

// TestE2EJSONResultExtractionAndInvalidOutput covers §9.1/§9.2: a fenced JSON
// answer is extracted verbatim, while a json task with non-JSON output fails
// result_invalid without burning retries.
func TestE2EJSONResultExtractionAndInvalidOutput(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.retryBase = 2 * time.Millisecond
	})
	firstID := env.createTaskOK(taskBody("", 2, "5s", "json"), map[string]string{"X-Fleet-Issuer": "ci"})
	first := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	answer := "Here is the result:\n```json\n{\"ok\":true,\"count\":2}\n```"
	if !rt.CompleteTurn(first.SessionID, first.Turn.ID, "completed", "stop", "", "", answer) {
		t.Fatal("CompleteTurn failed")
	}
	firstTask := env.waitTask(firstID, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if firstTask.Result == nil || !json.Valid(firstTask.Result.Output) {
		t.Fatalf("json result output = %+v", firstTask.Result)
	}
	var parsed map[string]any
	if err := json.Unmarshal(firstTask.Result.Output, &parsed); err != nil || parsed["ok"] != true || parsed["count"] != float64(2) {
		t.Fatalf("json output = %s (%v)", firstTask.Result.Output, err)
	}

	secondID := env.createTaskOK(taskBody("", 3, "5s", "json"), map[string]string{"X-Fleet-Issuer": "ci"})
	var second testutil.SubmittedTurn
	testutil.Eventually(t, 3*time.Second, func() bool {
		got := rt.SubmittedTurns()
		if len(got) >= 2 {
			second = got[1]
			return true
		}
		return false
	})
	if !rt.CompleteTurn(second.SessionID, second.Turn.ID, "completed", "stop", "", "", "this is not json") {
		t.Fatal("CompleteTurn second failed")
	}
	secondTask := env.waitTask(secondID, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskFailed
	})
	if secondTask.LastError == nil || secondTask.LastError.Code != "result_invalid" || secondTask.LastError.Retryable {
		t.Fatalf("invalid json error = %+v", secondTask.LastError)
	}
	if secondTask.Attempts != 1 {
		t.Fatalf("invalid json retried: attempts = %d", secondTask.Attempts)
	}
}

// TestE2EPlatoonSourceAndReducedPollingView covers §12.8/§14.4 step 7:
// platoon submits to fleet, the task executes end-to-end, and platoon polls a
// reduced snapshot (no attempts/nodes/sessions/leases) until success.
func TestE2EPlatoonSourceAndReducedPollingView(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	usage := domain.Usage{PromptTokens: 3, CompletionTokens: 4, TotalTokens: 7, CostUSD: 0.03}
	rt.SetUsage(usage)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})

	body := `{
	  "goal": "run the acceptance chain",
	  "acceptance": "qa passes",
	  "to": "node-a",
	  "timeout": "5s",
	  "metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
	}`
	headers := map[string]string{"X-Fleet-Issuer": "platoon", "Idempotency-Key": "platoon-1"}
	id := env.createTaskOK(body, headers)
	task := env.storeTask(id)
	if task.Issuer != "platoon" || task.Source != "platoon" || task.Metadata["platoon_to"] != "node-a" {
		t.Fatalf("platoon task = issuer=%s source=%s metadata=%v", task.Issuer, task.Source, task.Metadata)
	}

	env.waitTask(id, 2*time.Second, func(task domain.Task) bool { return task.State == domain.TaskRunning })
	status, raw := env.do(http.MethodGet, "/v1/tasks/"+id, "", map[string]string{"X-Fleet-Issuer": "platoon"})
	if status != http.StatusOK {
		t.Fatalf("platoon poll status=%d body=%s", status, raw)
	}
	var snap struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(raw, &snap); err != nil || snap.Status != "running" {
		t.Fatalf("running snapshot = %s (%v)", raw, err)
	}

	submitted := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	if !rt.CompleteTurn(submitted.SessionID, submitted.Turn.ID, "completed", "stop", "", "", "acceptance chain completed") {
		t.Fatal("CompleteTurn failed")
	}
	env.waitTask(id, 3*time.Second, func(task domain.Task) bool { return task.State == domain.TaskSucceeded })

	status, raw = env.do(http.MethodGet, "/v1/tasks/"+id+"/platoon", "", nil)
	if status != http.StatusOK {
		t.Fatalf("platoon endpoint status=%d body=%s", status, raw)
	}
	var final struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		Result *struct {
			Status  string          `json:"status"`
			Summary string          `json:"summary"`
			Usage   domain.Usage    `json:"usage"`
			Output  json.RawMessage `json:"output"`
		} `json:"result"`
		Error any `json:"error"`
	}
	if err := json.Unmarshal(raw, &final); err != nil {
		t.Fatalf("decode final snapshot: %v", err)
	}
	if final.ID != id || final.Status != "succeeded" || final.Error != nil ||
		final.Result == nil || final.Result.Summary != "acceptance chain completed" ||
		final.Result.Status != "succeeded" || final.Result.Usage != usage {
		t.Fatalf("final platoon snapshot = %s", raw)
	}
	for _, leaked := range []string{"attempts", "assigned_node", "runtime_session_id", "lease", "node_id"} {
		if strings.Contains(string(raw), `"`+leaked+`"`) {
			t.Fatalf("platoon snapshot leaked %q: %s", leaked, raw)
		}
	}
}

// TestE2EParentChildAllSuccess covers §9.5 through the real scheduler: the
// parent enters aggregating after its own turn succeeds, then a child success
// resolves the whole tree with deterministic child results.
func TestE2EParentChildAllSuccess(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})
	parentBody := `{
	  "goal": "parent goal",
	  "acceptance": "children finish",
	  "aggregation": "all_success",
	  "timeout": "5s",
	  "metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
	}`
	parentID := env.createTaskOK(parentBody, map[string]string{"X-Fleet-Issuer": "ci"})
	childBody := fmt.Sprintf(`{
	  "goal": "child goal",
	  "parent_id": %q,
	  "timeout": "5s",
	  "metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
	}`, parentID)
	childID := env.createTaskOK(childBody, map[string]string{"X-Fleet-Issuer": "ci"})

	var parentTurn, childTurn testutil.SubmittedTurn
	testutil.Eventually(t, 3*time.Second, func() bool {
		for _, s := range rt.SubmittedTurns() {
			if strings.Contains(s.Input, "parent goal") {
				parentTurn = s
			}
			if strings.Contains(s.Input, "child goal") {
				childTurn = s
			}
		}
		return parentTurn.Turn.ID != "" && childTurn.Turn.ID != ""
	})
	env.waitTask(parentID, 2*time.Second, func(task domain.Task) bool { return task.State == domain.TaskRunning })
	env.waitTask(childID, 2*time.Second, func(task domain.Task) bool { return task.State == domain.TaskRunning })

	if !rt.CompleteTurn(parentTurn.SessionID, parentTurn.Turn.ID, "completed", "stop", "", "", "parent done") {
		t.Fatal("CompleteTurn parent failed")
	}
	env.waitTask(parentID, 2*time.Second, func(task domain.Task) bool { return task.State == domain.TaskAggregating })
	env.waitTask(childID, 2*time.Second, func(task domain.Task) bool { return task.State == domain.TaskRunning })

	if !rt.CompleteTurn(childTurn.SessionID, childTurn.Turn.ID, "completed", "stop", "", "", "child done") {
		t.Fatal("CompleteTurn child failed")
	}
	child := env.waitTask(childID, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	parent := env.waitTask(parentID, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if child.Result == nil || child.Result.Summary != "child done" {
		t.Fatalf("child result = %+v", child.Result)
	}
	if parent.Result == nil || parent.Result.Summary != "parent done" ||
		len(parent.Result.Children) != 1 ||
		parent.Result.Children[0].TaskID != domain.TaskID(childID) ||
		parent.Result.Children[0].Status != domain.TaskSucceeded ||
		parent.Result.Children[0].Summary != "child done" {
		t.Fatalf("parent result = %+v", parent.Result)
	}
}

// TestE2ECrashRecoveryAdoptsUnpersistedTurn covers the crash window after the
// runtime accepted a turn but before fleet persisted the turn id: on restart
// the reconciler adopts the existing runtime turn/session instead of creating
// another session or submitting a second turn.
func TestE2ECrashRecoveryAdoptsUnpersistedTurn(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	runtimes := map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}
	dbPath := filepath.Join(t.TempDir(), "coord.db")
	env1 := newEnv(t, runtimes, func(o *envOptions) {
		o.dbPath = dbPath
		o.start = false
	})
	ctx := context.Background()
	id := env1.createTaskOK(taskBody("", 2, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})

	client, err := env1.factory.ForNode(ctx, domain.Node{ID: "node-a"})
	if err != nil {
		t.Fatalf("ForNode: %v", err)
	}
	sess, err := client.CreateSession(ctx, runtime.CreateSessionRequest{
		Title: "pre-crash session", Provider: "openai", Model: "gpt-test",
		Workspace: "/workspace/e2e",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	turn, err := client.SubmitTurn(ctx, sess.ID, "fix the login endpoint", "fleet-"+id+"-attempt-1-turn")
	if err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	now := time.Now().UTC()
	attempt := domain.Attempt{
		ID: "att_unpersisted_turn", TaskID: domain.TaskID(id), Number: 1, NodeID: "node-a",
		State: domain.AttemptDispatching, IdempotencyKey: id + ":1",
		DispatchAt: &now, CreatedAt: now, UpdatedAt: now,
	}
	if _, err := env1.db.ClaimTask(ctx, domain.TaskID(id), "node-a", attempt,
		"crashed-coordinator", 30*time.Second, []byte(`{"node_id":"node-a"}`), now); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	attempt.RuntimeSessionID = sess.ID
	if err := env1.db.UpdateAttempt(ctx, attempt, domain.AttemptDispatching); err != nil {
		t.Fatalf("persist session id before crash: %v", err)
	}
	env1.close()

	env2 := newEnv(t, runtimes, func(o *envOptions) { o.dbPath = dbPath })
	env2.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	attempts := env2.attempts(id)
	if len(attempts) != 1 || attempts[0].ID != "att_unpersisted_turn" ||
		attempts[0].State != domain.AttemptRunning || attempts[0].RuntimeSessionID != sess.ID ||
		attempts[0].RuntimeTurnID != turn.ID {
		t.Fatalf("recovered attempt = %+v", attempts)
	}
	if len(rt.Sessions()) != 1 || len(rt.SubmittedTurns()) != 1 || len(rt.CreateSessionRequests()) != 1 {
		t.Fatalf("restart duplicated runtime work: sessions=%d turns=%d creates=%d",
			len(rt.Sessions()), len(rt.SubmittedTurns()), len(rt.CreateSessionRequests()))
	}

	if !rt.CompleteTurn(sess.ID, turn.ID, "completed", "stop", "", "", "adopted result") {
		t.Fatal("CompleteTurn failed")
	}
	final := env2.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if final.Attempts != 1 || final.Result == nil || final.Result.Summary != "adopted result" ||
		final.Result.Runtime == nil || final.Result.Runtime.SessionID != sess.ID ||
		final.Result.Runtime.TurnID != turn.ID {
		t.Fatalf("recovered task = %+v result=%+v", final, final.Result)
	}
	if len(rt.Sessions()) != 1 || len(rt.SubmittedTurns()) != 1 {
		t.Fatalf("recovery duplicated runtime work: sessions=%d turns=%d",
			len(rt.Sessions()), len(rt.SubmittedTurns()))
	}
}

// TestE2EAuditChainVerifyAndListing covers the W-16 control-plane audit path
// through the real API/SQLite stack: node registration, task creation and
// cancellation are hash-chained and verifiable over HTTP.
func TestE2EAuditChainVerifyAndListing(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})
	id := env.createTaskOK(taskBody("", 2, "5s", "text"), map[string]string{"X-Fleet-Issuer": "alice"})
	status, raw := env.do(http.MethodPost, "/v1/tasks/"+id+"/cancel", "", map[string]string{"X-Fleet-Issuer": "bob"})
	if status != http.StatusAccepted && status != http.StatusOK {
		t.Fatalf("cancel status = %d body=%s", status, raw)
	}

	status, raw = env.do(http.MethodGet, "/v1/audit/verify", "", nil)
	if status != http.StatusOK {
		t.Fatalf("verify status = %d body=%s", status, raw)
	}
	var verify struct {
		OK        bool   `json:"ok"`
		Events    int64  `json:"events"`
		HeadHash  string `json:"head_hash"`
		BrokenSeq int64  `json:"broken_seq"`
	}
	if err := json.Unmarshal(raw, &verify); err != nil {
		t.Fatal(err)
	}
	if !verify.OK || verify.Events < 3 || verify.HeadHash == "" || verify.BrokenSeq != 0 {
		t.Fatalf("verify = %+v", verify)
	}

	status, raw = env.do(http.MethodGet, "/v1/audit/events?after=0&limit=100", "", nil)
	if status != http.StatusOK {
		t.Fatalf("events status = %d body=%s", status, raw)
	}
	var list struct {
		Events []struct {
			Seq    int64           `json:"seq"`
			Actor  string          `json:"actor"`
			Action string          `json:"action"`
			TaskID *string         `json:"task_id"`
			Detail json.RawMessage `json:"detail"`
		} `json:"events"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, ev := range list.Events {
		seen[ev.Action] = true
		if ev.Action == "task.create" {
			if ev.Actor != "alice" || ev.TaskID == nil || *ev.TaskID != id {
				t.Fatalf("task.create audit = %+v", ev)
			}
			if strings.Contains(string(ev.Detail), "fix the login endpoint") {
				t.Fatalf("audit leaked goal: %s", ev.Detail)
			}
		}
		if ev.Action == "task.cancel" && ev.Actor != "bob" {
			t.Fatalf("task.cancel actor = %q", ev.Actor)
		}
	}
	for _, action := range []string{"node.registered", "task.create", "task.cancel"} {
		if !seen[action] {
			t.Fatalf("missing audit action %q in %+v", action, list.Events)
		}
	}
}
