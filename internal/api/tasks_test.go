package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/id"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/store"
)

func newTaskServer(t *testing.T) (*Server, *store.DB) {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "api.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	resSvc := results.New(results.Deps{Store: db})
	return New(Deps{Store: db, Results: resSvc, IDs: id.New(), Version: "test"}), db
}

func doJSON(t *testing.T, srv *Server, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode %q: %v", rec.Body.String(), err)
	}
	return out
}

const taskBody = `{
  "goal": "fix the login endpoint",
  "acceptance": "tests pass",
  "capabilities": {"required": {"os": "linux"}},
  "timeout": "10m",
  "metadata": {"issuer": "spoofed", "zone": "lan"}
}`

func TestCreateGetAndListTask(t *testing.T) {
	srv, _ := newTaskServer(t)
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", taskBody, map[string]string{
		"X-Fleet-Issuer": "platoon",
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d body = %s", rec.Code, rec.Body.String())
	}
	created := decode[taskCreatedResponse](t, rec)
	if created.ID == "" || created.State != domain.TaskQueued || created.Issuer != "platoon" {
		t.Fatalf("created = %+v", created)
	}

	rec = doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get status = %d body = %s", rec.Code, rec.Body.String())
	}
	detail := decode[taskDetailResponse](t, rec)
	if detail.Task.Goal != "fix the login endpoint" {
		t.Fatalf("task = %+v", detail.Task)
	}
	if detail.Task.Metadata["issuer"] != "" {
		t.Fatalf("body issuer leaked into metadata: %+v", detail.Task.Metadata)
	}

	rec = doJSON(t, srv, http.MethodGet, "/v1/tasks", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d", rec.Code)
	}
	list := decode[listTasksResponse](t, rec)
	if len(list.Tasks) != 1 || list.Tasks[0].ID != created.ID {
		t.Fatalf("list = %+v", list)
	}

	rec = doJSON(t, srv, http.MethodGet, "/v1/tasks/tsk_missing", "", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing status = %d", rec.Code)
	}
}

func TestCreateTaskIdempotencyAndValidation(t *testing.T) {
	srv, _ := newTaskServer(t)
	headers := map[string]string{"Idempotency-Key": "k1", "X-Fleet-Issuer": "ci"}

	first := doJSON(t, srv, http.MethodPost, "/v1/tasks", taskBody, headers)
	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d body = %s", first.Code, first.Body.String())
	}
	created := decode[taskCreatedResponse](t, first)

	replay := doJSON(t, srv, http.MethodPost, "/v1/tasks", taskBody, headers)
	if replay.Code != http.StatusOK {
		t.Fatalf("replay status = %d body = %s", replay.Code, replay.Body.String())
	}
	if again := decode[taskCreatedResponse](t, replay); again.ID != created.ID {
		t.Fatalf("replay id = %s, want %s", again.ID, created.ID)
	}

	conflict := doJSON(t, srv, http.MethodPost, "/v1/tasks", `{"goal":"different"}`, headers)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("conflict status = %d body = %s", conflict.Code, conflict.Body.String())
	}
	if body := decode[errorBody](t, conflict); body.Error.Code != "idempotency_conflict" {
		t.Fatalf("conflict code = %q", body.Error.Code)
	}

	unknown := doJSON(t, srv, http.MethodPost, "/v1/tasks", `{"goal":"x","oops":true}`, nil)
	if unknown.Code != http.StatusBadRequest {
		t.Fatalf("unknown field status = %d", unknown.Code)
	}
	empty := doJSON(t, srv, http.MethodPost, "/v1/tasks", `{"goal":"   "}`, nil)
	if empty.Code != http.StatusBadRequest {
		t.Fatalf("empty goal status = %d", empty.Code)
	}
	badTimeout := doJSON(t, srv, http.MethodPost, "/v1/tasks", `{"goal":"x","timeout":"soon"}`, nil)
	if badTimeout.Code != http.StatusBadRequest {
		t.Fatalf("bad timeout status = %d", badTimeout.Code)
	}
}

func TestCancelAndRetryTask(t *testing.T) {
	srv, db := newTaskServer(t)
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", taskBody, nil)
	created := decode[taskCreatedResponse](t, rec)

	rec = doJSON(t, srv, http.MethodPost, "/v1/tasks/"+created.ID+"/cancel", "", nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("cancel status = %d body = %s", rec.Code, rec.Body.String())
	}
	if n := decode[map[string]int](t, rec)["cancelled_tasks"]; n != 1 {
		t.Fatalf("cancelled_tasks = %d", n)
	}
	rec = doJSON(t, srv, http.MethodPost, "/v1/tasks/"+created.ID+"/cancel", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("second cancel status = %d", rec.Code)
	}

	task, err := db.GetTask(context.Background(), domain.TaskID(created.ID))
	if err != nil {
		t.Fatal(err)
	}
	if task.State != domain.TaskCancelled {
		t.Fatalf("state = %s", task.State)
	}

	// Retry is only legal from failed/awaiting_human.
	rec = doJSON(t, srv, http.MethodPost, "/v1/tasks/"+created.ID+"/retry", "", nil)
	if rec.Code != http.StatusConflict {
		t.Fatalf("retry cancelled status = %d body = %s", rec.Code, rec.Body.String())
	}

	failed := doJSON(t, srv, http.MethodPost, "/v1/tasks", `{"goal":"will fail"}`, nil)
	failedTask := decode[taskCreatedResponse](t, failed)
	if err := db.UpdateTask(context.Background(), domain.TaskID(failedTask.ID), 1, func(t *domain.Task) error {
		t.State = domain.TaskFailed
		t.LastError = &domain.TaskError{Code: "provider_error", Message: "boom"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	rec = doJSON(t, srv, http.MethodPost, "/v1/tasks/"+failedTask.ID+"/retry", "", map[string]string{
		"X-Fleet-Issuer": "alice",
	})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("retry status = %d body = %s", rec.Code, rec.Body.String())
	}
	body := decode[map[string]any](t, rec)
	if body["state"] != string(domain.TaskQueued) {
		t.Fatalf("retry body = %+v", body)
	}
}

func TestTaskEventsSSEReplaysAndCloses(t *testing.T) {
	srv, _ := newTaskServer(t)
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", taskBody, nil)
	created := decode[taskCreatedResponse](t, rec)
	doJSON(t, srv, http.MethodPost, "/v1/tasks/"+created.ID+"/cancel", "", nil)

	rec = doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID+"/events", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("events status = %d body = %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("content type = %q", ct)
	}
	raw := rec.Body.String()
	if !strings.Contains(raw, "event: task.created") || !strings.Contains(raw, "event: task.cancelled") {
		t.Fatalf("events body = %s", raw)
	}
	if !strings.Contains(raw, "id: 1") {
		t.Fatalf("missing event id: %s", raw)
	}

	// Last-Event-ID skips already delivered events.
	rec = doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID+"/events", "", map[string]string{
		"Last-Event-ID": "1",
	})
	if strings.Contains(rec.Body.String(), "event: task.created") {
		t.Fatalf("replayed before cursor: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "event: task.cancelled") {
		t.Fatalf("missing tail event: %s", rec.Body.String())
	}

	bad := doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID+"/events", "", map[string]string{
		"Last-Event-ID": "nope",
	})
	if bad.Code != http.StatusBadRequest {
		t.Fatalf("bad cursor status = %d", bad.Code)
	}
}

func TestTaskEventsSSEReplayTruncatedHeader(t *testing.T) {
	srv, db := newTaskServer(t)
	ctx := context.Background()
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", taskBody, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body = %s", rec.Code, rec.Body.String())
	}
	created := decode[taskCreatedResponse](t, rec)
	cancel := doJSON(t, srv, http.MethodPost, "/v1/tasks/"+created.ID+"/cancel", "", nil)
	if cancel.Code != http.StatusAccepted {
		t.Fatalf("cancel status = %d body = %s", cancel.Code, cancel.Body.String())
	}

	// Nothing pruned yet: replay from the beginning is complete.
	rec = doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID+"/events", "", map[string]string{
		"Last-Event-ID": "0",
	})
	if got := rec.Header().Get("X-Fleet-Replay-Truncated"); got != "" {
		t.Fatalf("truncated header before pruning = %q, want empty", got)
	}
	if !strings.Contains(rec.Body.String(), "id: 1") || !strings.Contains(rec.Body.String(), "id: 2") {
		t.Fatalf("full replay missing events: %s", rec.Body.String())
	}

	// Retention removes both events; the next append must continue at seq 3,
	// not restart at 1.
	n, err := db.PruneTaskEvents(ctx, time.Now().Add(time.Hour), 100)
	if err != nil || n != 2 {
		t.Fatalf("PruneTaskEvents = %d, %v; want 2", n, err)
	}
	seq, err := db.AppendTaskEvent(ctx, domain.TaskEvent{
		TaskID: domain.TaskID(created.ID), Type: domain.EventTaskProgress,
		Payload: json.RawMessage(`{"late":true}`), CreatedAt: time.Now().UTC().Add(time.Hour),
	})
	if err != nil || seq != 3 {
		t.Fatalf("AppendTaskEvent seq = %d, %v; want 3", seq, err)
	}

	// Cursor 0 lost events 1 and 2; cursor 1 lost event 2. Both get the
	// truncation header and only the retained tail.
	for _, cursor := range []string{"0", "1"} {
		rec = doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID+"/events", "", map[string]string{
			"Last-Event-ID": cursor,
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("cursor %s status = %d body = %s", cursor, rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("X-Fleet-Replay-Truncated"); got != "true" {
			t.Fatalf("cursor %s truncated header = %q, want true", cursor, got)
		}
		body := rec.Body.String()
		if !strings.Contains(body, "id: 3") || strings.Contains(body, "id: 1") || strings.Contains(body, "id: 2") {
			t.Fatalf("cursor %s replay body = %s", cursor, body)
		}
	}

	// Cursor at the watermark has every event after it, so no truncation.
	rec = doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID+"/events", "", map[string]string{
		"Last-Event-ID": "2",
	})
	if got := rec.Header().Get("X-Fleet-Replay-Truncated"); got != "" {
		t.Fatalf("cursor at watermark truncated header = %q, want empty", got)
	}
	if !strings.Contains(rec.Body.String(), "id: 3") {
		t.Fatalf("tail replay missing event 3: %s", rec.Body.String())
	}
}

func TestCreateTaskParentValidation(t *testing.T) {
	srv, _ := newTaskServer(t)
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", `{"goal":"child","parent_id":"tsk_missing"}`, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d body = %s", rec.Code, rec.Body.String())
	}
	if body := decode[errorBody](t, rec); body.Error.Code != "parent_not_found" {
		t.Fatalf("code = %q", body.Error.Code)
	}
}

func TestCreateTaskInfraFailureBudget(t *testing.T) {
	srv, _ := newTaskServer(t)

	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", taskBody, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("default status = %d body = %s", rec.Code, rec.Body.String())
	}
	created := decode[taskCreatedResponse](t, rec)
	rec = doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get status = %d body = %s", rec.Code, rec.Body.String())
	}
	view := decode[taskDetailResponse](t, rec).Task
	if view.InfraFailures != 0 || view.MaxInfraFailures != domain.DefaultMaxInfraFailures {
		t.Fatalf("default infra fields = %+v", view)
	}

	custom := `{"goal":"infra budget","max_attempts":10,"max_infra_failures":2}`
	rec = doJSON(t, srv, http.MethodPost, "/v1/tasks", custom, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("custom status = %d body = %s", rec.Code, rec.Body.String())
	}
	created = decode[taskCreatedResponse](t, rec)
	rec = doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID, "", nil)
	view = decode[taskDetailResponse](t, rec).Task
	if view.MaxAttempts != 10 || view.MaxInfraFailures != 2 || view.InfraFailures != 0 {
		t.Fatalf("custom infra fields = %+v", view)
	}

	bad := doJSON(t, srv, http.MethodPost, "/v1/tasks", `{"goal":"bad","max_infra_failures":0}`, nil)
	if bad.Code != http.StatusBadRequest {
		t.Fatalf("invalid max_infra_failures status = %d body = %s", bad.Code, bad.Body.String())
	}
}

func TestReportAttemptResult(t *testing.T) {
	srv, db := newTaskServer(t)
	ctx := context.Background()
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", taskBody, nil)
	created := decode[taskCreatedResponse](t, rec)

	if err := db.UpsertNode(ctx, domain.Node{
		ID: "node-a", Status: domain.NodeHealthy, MaxConcurrent: 4, Weight: 1,
		LastHeartbeat: time.Now().UTC(), RegisteredAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	for _, state := range []domain.TaskState{domain.TaskScheduled, domain.TaskDispatching} {
		cur, err := db.GetTask(ctx, domain.TaskID(created.ID))
		if err != nil {
			t.Fatal(err)
		}
		if err := db.UpdateTask(ctx, cur.ID, cur.Version, func(tt *domain.Task) error {
			tt.State = state
			if state == domain.TaskDispatching {
				tt.Attempts = 1
				node := domain.NodeID("node-a")
				tt.AssignedNode = &node
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.CreateAttempt(ctx, domain.Attempt{
		ID: "att_1", TaskID: domain.TaskID(created.ID), Number: 1, NodeID: "node-a",
		State: domain.AttemptDispatching, IdempotencyKey: created.ID + ":1",
		CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	body := `{"status":"succeeded","summary":"done","usage":{"total_tokens":12},"session_id":"ses_1","turn_id":"turn_1"}`
	rec = doJSON(t, srv, http.MethodPost, "/v1/tasks/"+created.ID+"/attempts/att_1/result", body, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("report status = %d body = %s", rec.Code, rec.Body.String())
	}
	var reported struct {
		Task   taskView           `json:"task"`
		Result *domain.TaskResult `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &reported); err != nil {
		t.Fatal(err)
	}
	if reported.Task.State != domain.TaskSucceeded || reported.Result == nil || reported.Result.Summary != "done" {
		t.Fatalf("reported = %+v", reported)
	}
	if reported.Task.Result == nil || reported.Task.Result.Usage.TotalTokens != 12 {
		t.Fatalf("task result = %+v", reported.Task.Result)
	}
	if reported.Task.UsageTotal.TotalTokens != 12 || reported.Task.UsageWinning.TotalTokens != 12 {
		t.Fatalf("reported usage total=%+v winning=%+v, want 12 tokens each",
			reported.Task.UsageTotal, reported.Task.UsageWinning)
	}
	detailRec := doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID, "", nil)
	detailView := decode[taskDetailResponse](t, detailRec).Task
	if detailView.UsageTotal.TotalTokens != 12 || detailView.UsageWinning.TotalTokens != 12 {
		t.Fatalf("detail usage total=%+v winning=%+v", detailView.UsageTotal, detailView.UsageWinning)
	}
	listRec := doJSON(t, srv, http.MethodGet, "/v1/tasks", "", nil)
	listView := decode[listTasksResponse](t, listRec)
	if len(listView.Tasks) != 1 || listView.Tasks[0].UsageTotal.TotalTokens != 12 ||
		listView.Tasks[0].UsageWinning.TotalTokens != 12 {
		t.Fatalf("list usage = %+v", listView.Tasks)
	}

	// A duplicate report is idempotent and must not schedule a retry.
	before := reported.Task.Version
	rec = doJSON(t, srv, http.MethodPost, "/v1/tasks/"+created.ID+"/attempts/att_1/result", body, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("duplicate status = %d body = %s", rec.Code, rec.Body.String())
	}
	again := decode[map[string]taskView](t, rec)["task"]
	if again.Version != before || again.State != domain.TaskSucceeded {
		t.Fatalf("duplicate changed task: %+v", again)
	}

	bad := doJSON(t, srv, http.MethodPost, "/v1/tasks/"+created.ID+"/attempts/att_1/result",
		`{"status":"exploded"}`, nil)
	if bad.Code != http.StatusBadRequest {
		t.Fatalf("bad status = %d", bad.Code)
	}
	missing := doJSON(t, srv, http.MethodPost, "/v1/tasks/"+created.ID+"/attempts/att_missing/result",
		`{"status":"succeeded"}`, nil)
	if missing.Code != http.StatusNotFound {
		t.Fatalf("missing attempt status = %d body = %s", missing.Code, missing.Body.String())
	}
}

func TestCreateTaskInputsPersistedAndValidated(t *testing.T) {
	srv, _ := newTaskServer(t)
	body := `{
		"goal": "use the attached references",
		"inputs": [
			{"uri": "file:///tmp/spec.md", "metadata": {"role": "spec"}},
			{"kind": "url", "uri": "https://example.com/context", "sha256": "cafe", "size": 42}
		]
	}`
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", body, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body = %s", rec.Code, rec.Body.String())
	}
	created := decode[taskCreatedResponse](t, rec)
	rec = doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get status = %d body = %s", rec.Code, rec.Body.String())
	}
	view := decode[taskDetailResponse](t, rec).Task
	if len(view.Inputs) != 2 {
		t.Fatalf("inputs = %+v", view.Inputs)
	}
	if view.Inputs[0].Kind != "file" || view.Inputs[0].URI != "file:///tmp/spec.md" ||
		view.Inputs[0].Metadata["role"] != "spec" {
		t.Fatalf("first input = %+v", view.Inputs[0])
	}
	if view.Inputs[1].Kind != "url" || view.Inputs[1].SHA256 != "cafe" || view.Inputs[1].Size != 42 {
		t.Fatalf("second input = %+v", view.Inputs[1])
	}

	invalid := []string{
		`{"goal":"x","inputs":[{"uri":"ftp://example.com/x"}]}`,
		`{"goal":"x","inputs":[{"uri":"file:///tmp/a b"}]}`,
		`{"goal":"x","inputs":[{"uri":"file:///tmp/dup"},{"uri":"file:///tmp/dup"}]}`,
		`{"goal":"x","inputs":[{"uri":""}]}`,
	}
	for _, payload := range invalid {
		rec = doJSON(t, srv, http.MethodPost, "/v1/tasks", payload, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("invalid inputs status = %d body = %s payload = %s", rec.Code, rec.Body.String(), payload)
		}
		if errBody := decode[errorBody](t, rec); errBody.Error.Code != "invalid_request" {
			t.Fatalf("invalid inputs code = %q", errBody.Error.Code)
		}
	}
}

func TestTaskViewsExposeUsageTotals(t *testing.T) {
	srv, db := newTaskServer(t)
	ctx := context.Background()

	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", `{"goal":"usage read surface"}`, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body = %s", rec.Code, rec.Body.String())
	}
	created := decode[taskCreatedResponse](t, rec)

	// New tasks still serialize both usage objects (zero values) so clients
	// can rely on the documented §9.3 keys before the first result arrives.
	detailRec := doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID, "", nil)
	var detailRaw map[string]any
	if err := json.Unmarshal(detailRec.Body.Bytes(), &detailRaw); err != nil {
		t.Fatalf("decode raw detail: %v", err)
	}
	taskRaw, _ := detailRaw["task"].(map[string]any)
	if _, ok := taskRaw["usage_total"]; !ok {
		t.Fatalf("detail task missing usage_total: %s", detailRec.Body.String())
	}
	if _, ok := taskRaw["usage_winning"]; !ok {
		t.Fatalf("detail task missing usage_winning: %s", detailRec.Body.String())
	}

	// Seed persisted totals through the store (values are produced by the
	// results service, covered in internal/results) and verify both read
	// endpoints expose the same task-level usage split (§9.3).
	total := domain.Usage{PromptTokens: 9, CompletionTokens: 6, TotalTokens: 15, CostUSD: 0.375}
	winning := domain.Usage{PromptTokens: 7, CompletionTokens: 3, TotalTokens: 10, CostUSD: 0.25}
	cur, err := db.GetTask(ctx, domain.TaskID(created.ID))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateTask(ctx, cur.ID, cur.Version, func(tt *domain.Task) error {
		tt.UsageTotal = total
		tt.UsageWinning = winning
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	detail := decode[taskDetailResponse](t, doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID, "", nil)).Task
	if detail.UsageTotal != total || detail.UsageWinning != winning {
		t.Fatalf("detail usage total=%+v winning=%+v, want %+v / %+v",
			detail.UsageTotal, detail.UsageWinning, total, winning)
	}
	list := decode[listTasksResponse](t, doJSON(t, srv, http.MethodGet, "/v1/tasks", "", nil))
	if len(list.Tasks) != 1 || list.Tasks[0].UsageTotal != total || list.Tasks[0].UsageWinning != winning {
		t.Fatalf("list usage = %+v", list.Tasks)
	}
}

func TestCreateTaskMinRuntimeVersionValidationAndView(t *testing.T) {
	srv, _ := newTaskServer(t)

	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", `{"goal":"no floor"}`, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("default status = %d body = %s", rec.Code, rec.Body.String())
	}
	plain := decode[taskCreatedResponse](t, rec)
	detailRec := doJSON(t, srv, http.MethodGet, "/v1/tasks/"+plain.ID, "", nil)
	plainView := decode[taskDetailResponse](t, detailRec).Task
	if plainView.MinRuntimeVersion != "" {
		t.Fatalf("default min_runtime_version = %q, want empty", plainView.MinRuntimeVersion)
	}
	var raw map[string]any
	if err := json.Unmarshal(detailRec.Body.Bytes(), &raw); err != nil {
		t.Fatal(err)
	}
	if _, present := raw["task"].(map[string]any)["min_runtime_version"]; present {
		t.Fatalf("unset min_runtime_version should be omitted: %s", detailRec.Body.String())
	}

	rec = doJSON(t, srv, http.MethodPost, "/v1/tasks", `{"goal":"needs new runtime","min_runtime_version":"v1.2"}`, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("canonical status = %d body = %s", rec.Code, rec.Body.String())
	}
	created := decode[taskCreatedResponse](t, rec)
	detailRec = doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID, "", nil)
	if detailRec.Code != http.StatusOK {
		t.Fatalf("get status = %d body = %s", detailRec.Code, detailRec.Body.String())
	}
	view := decode[taskDetailResponse](t, detailRec).Task
	if view.MinRuntimeVersion != "1.2.0" {
		t.Fatalf("min_runtime_version = %q, want canonical 1.2.0", view.MinRuntimeVersion)
	}
	listRec := doJSON(t, srv, http.MethodGet, "/v1/tasks", "", nil)
	list := decode[listTasksResponse](t, listRec)
	found := false
	for _, task := range list.Tasks {
		if task.ID == created.ID {
			found = true
			if task.MinRuntimeVersion != "1.2.0" {
				t.Fatalf("list min_runtime_version = %q, want 1.2.0", task.MinRuntimeVersion)
			}
		}
	}
	if !found {
		t.Fatalf("created task missing from list: %+v", list.Tasks)
	}

	for _, bad := range []string{"dev", "1.2.3.4", "1.2-rc1", "-1", "1.x"} {
		payload := `{"goal":"bad floor","min_runtime_version":"` + bad + `"}`
		rec = doJSON(t, srv, http.MethodPost, "/v1/tasks", payload, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("invalid min_runtime_version %q status = %d body = %s", bad, rec.Code, rec.Body.String())
		}
		if body := decode[errorBody](t, rec); body.Error.Code != "invalid_request" {
			t.Fatalf("invalid min_runtime_version %q code = %q", bad, body.Error.Code)
		}
	}
}

func TestCreateTaskDeadlineValidationAndView(t *testing.T) {
	srv, db := newTaskServer(t)

	plainRec := doJSON(t, srv, http.MethodPost, "/v1/tasks", `{"goal":"no deadline"}`, nil)
	if plainRec.Code != http.StatusCreated {
		t.Fatalf("default status = %d body = %s", plainRec.Code, plainRec.Body.String())
	}
	plain := decode[taskCreatedResponse](t, plainRec)
	plainDetail := doJSON(t, srv, http.MethodGet, "/v1/tasks/"+plain.ID, "", nil)
	if plainDetail.Code != http.StatusOK {
		t.Fatalf("default get status = %d body = %s", plainDetail.Code, plainDetail.Body.String())
	}
	if view := decode[taskDetailResponse](t, plainDetail).Task; view.Deadline != nil {
		t.Fatalf("default deadline = %v, want nil", view.Deadline)
	}
	var raw map[string]any
	if err := json.Unmarshal(plainDetail.Body.Bytes(), &raw); err != nil {
		t.Fatal(err)
	}
	if _, present := raw["task"].(map[string]any)["deadline"]; present {
		t.Fatalf("unset deadline should be omitted: %s", plainDetail.Body.String())
	}

	zone := time.FixedZone("CST", 8*3600)
	want := time.Date(2030, 1, 2, 3, 4, 5, 0, zone)
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks",
		`{"goal":"bounded task","deadline":"`+want.Format(time.RFC3339)+`"}`, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("deadline create status = %d body = %s", rec.Code, rec.Body.String())
	}
	created := decode[taskCreatedResponse](t, rec)
	stored, err := db.GetTask(context.Background(), domain.TaskID(created.ID))
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if stored.Deadline == nil || !stored.Deadline.Equal(want) || stored.Deadline.Location() != time.UTC {
		t.Fatalf("stored deadline = %v, want %v UTC", stored.Deadline, want.UTC())
	}
	detailRec := doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID, "", nil)
	if detailRec.Code != http.StatusOK {
		t.Fatalf("deadline get status = %d body = %s", detailRec.Code, detailRec.Body.String())
	}
	view := decode[taskDetailResponse](t, detailRec).Task
	if view.Deadline == nil || !view.Deadline.Equal(want) || !strings.HasSuffix(view.Deadline.Format(time.RFC3339), "Z") {
		t.Fatalf("deadline = %v, want %v UTC", view.Deadline, want.UTC())
	}
	list := decode[listTasksResponse](t, doJSON(t, srv, http.MethodGet, "/v1/tasks", "", nil))
	found := false
	for _, task := range list.Tasks {
		if task.ID == created.ID {
			found = true
			if task.Deadline == nil || !task.Deadline.Equal(want) {
				t.Fatalf("list deadline = %v, want %v", task.Deadline, want)
			}
		}
	}
	if !found {
		t.Fatalf("created deadline task missing from list: %+v", list.Tasks)
	}

	// Past deadlines are accepted and enforced by the scheduler, matching the
	// queued-expiry path and avoiding client/coordinator clock-skew rejects.
	past := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	rec = doJSON(t, srv, http.MethodPost, "/v1/tasks",
		`{"goal":"past deadline","deadline":"`+past.Format(time.RFC3339)+`"}`, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("past deadline status = %d body = %s", rec.Code, rec.Body.String())
	}
	pastTask := decode[taskCreatedResponse](t, rec)
	pastStored, err := db.GetTask(context.Background(), domain.TaskID(pastTask.ID))
	if err != nil || pastStored.Deadline == nil || !pastStored.Deadline.Equal(past) {
		t.Fatalf("past deadline task = %+v err=%v", pastStored, err)
	}

	before, _, err := db.ListTasks(context.Background(), domain.TaskFilter{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{
		`{"goal":"bad deadline","deadline":"tomorrow"}`,
		`{"goal":"bad deadline","deadline":"2026-13-01T00:00:00Z"}`,
		`{"goal":"bad deadline","deadline":12345}`,
		`{"goal":"bad deadline","deadline":""}`,
	} {
		rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", body, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("invalid deadline %s status = %d body = %s", body, rec.Code, rec.Body.String())
		}
		if got := decode[errorBody](t, rec); got.Error.Code != "invalid_request" {
			t.Fatalf("invalid deadline %s code = %q", body, got.Error.Code)
		}
	}
	after, _, err := db.ListTasks(context.Background(), domain.TaskFilter{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before) {
		t.Fatalf("invalid deadline created tasks: before=%d after=%d", len(before), len(after))
	}
}
