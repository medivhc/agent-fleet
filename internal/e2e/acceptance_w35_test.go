package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// w35Do issues one HTTP request and keeps the response headers so acceptance
// assertions can inspect SSE replay headers as well as the body.
func w35Do(e *env, method, path, body string, headers map[string]string) (int, http.Header, []byte) {
	e.t.Helper()
	var reader io.Reader
	if body != "" {
		reader = bytes.NewBufferString(body)
	}
	req, err := http.NewRequest(method, e.srv.URL+path, reader)
	if err != nil {
		e.t.Fatalf("new request: %v", err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		e.t.Fatalf("read %s %s: %v", method, path, err)
	}
	return resp.StatusCode, resp.Header.Clone(), raw
}

// TestE2EAcceptanceW35SSEReplayTruncationAndCancelChain walks the full task
// chain with the W-34 retention watermark in play:
//
//	POST /v1/tasks (inputs + Idempotency-Key)
//	→ scheduler claim/dispatch to a real HTTP fake runtime
//	→ store retention prunes all persisted events of the running task
//	→ POST /v1/tasks/{id}/cancel still appends task.cancelled with a
//	  monotonic seq (no restart at 1)
//	→ GET /v1/tasks/{id}/events sets X-Fleet-Replay-Truncated for cursors
//	  older than the watermark, via Last-Event-ID and ?after=, while keeping
//	  the header off at/above the watermark and on unpruned tasks.
func TestE2EAcceptanceW35SSEReplayTruncationAndCancelChain(t *testing.T) {
	ctx := context.Background()
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})

	body := `{
		"goal": "verify replay truncation over the task chain",
		"acceptance": "watermark drives the replay header",
		"inputs": [
			{"uri": "file:///tmp/w35/spec.md", "metadata": {"role": "spec"}},
			{"kind": "url", "uri": "https://example.com/w35/context", "sha256": "cafe", "size": 12}
		],
		"capabilities": {"required": {"os": "linux"}},
		"max_attempts": 1,
		"timeout": "10s",
		"result_format": "text",
		"metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
	}`
	headers := map[string]string{"Idempotency-Key": "w35-cancel-1", "X-Fleet-Issuer": "ci"}
	status, created := env.postTask(body, headers)
	if status != http.StatusCreated || created.ID == "" || created.State != "queued" || created.Issuer != "ci" {
		t.Fatalf("create status=%d task=%+v", status, created)
	}
	taskID := created.ID
	taskIDDomain := domain.TaskID(taskID)

	// Idempotent replay and body-conflict semantics still hold alongside inputs.
	if replayStatus, replay := env.postTask(body, headers); replayStatus != http.StatusOK || replay.ID != taskID {
		t.Fatalf("idempotent replay status=%d task=%+v", replayStatus, replay)
	}
	status, raw := env.do(http.MethodPost, "/v1/tasks", `{"goal":"different"}`, headers)
	if status != http.StatusConflict || decodeWireError(t, raw).Error.Code != "idempotency_conflict" {
		t.Fatalf("idempotency conflict status=%d body=%s", status, raw)
	}

	// Inputs are persisted normalized and reach the runtime turn.
	detail := env.getTask(taskID)
	if len(detail.Task.Inputs) != 2 || detail.Task.Inputs[0].Kind != "file" ||
		detail.Task.Inputs[1].URI != "https://example.com/w35/context" {
		t.Fatalf("normalized inputs = %+v", detail.Task.Inputs)
	}
	sub := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	if sub.IdempotencyKey != "fleet-"+taskID+"-attempt-1-turn" {
		t.Fatalf("turn idempotency key = %q", sub.IdempotencyKey)
	}
	for _, want := range []string{"输入：", "file:///tmp/w35/spec.md", "https://example.com/w35/context"} {
		if !strings.Contains(sub.Input, want) {
			t.Fatalf("turn input missing %q: %q", want, sub.Input)
		}
	}
	env.waitTask(taskID, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})

	// Retention prunes every event persisted so far (task.created .. task.running).
	before, _, err := env.db.ListTaskEvents(ctx, taskIDDomain, 0, 500)
	if err != nil {
		t.Fatalf("ListTaskEvents before prune: %v", err)
	}
	if len(before) < 4 || before[0].Seq != 1 || before[0].Type != domain.EventTaskCreated {
		t.Fatalf("events before prune = %+v", before)
	}
	watermark := before[len(before)-1].Seq
	cutoff := time.Now().UTC().Add(time.Hour)
	pruned, err := env.db.PruneTaskEvents(ctx, cutoff, 100)
	if err != nil || pruned != int64(len(before)) {
		t.Fatalf("PruneTaskEvents = %d, %v; want %d", pruned, err, len(before))
	}
	if seq, err := env.db.TaskEventPrunedThroughSeq(ctx, taskIDDomain); err != nil || seq != watermark {
		t.Fatalf("pruned watermark = %d, %v; want %d", seq, err, watermark)
	}
	if remaining, _, err := env.db.ListTaskEvents(ctx, taskIDDomain, 0, 500); err != nil || len(remaining) != 0 {
		t.Fatalf("remaining events after prune = %+v, %v; want empty", remaining, err)
	}

	// Cancelling the running task is a real product write after prune: the new
	// task.cancelled event must continue at watermark+1 rather than restart at 1.
	status, raw = env.do(http.MethodPost, "/v1/tasks/"+taskID+"/cancel", "", nil)
	if status != http.StatusAccepted {
		t.Fatalf("cancel status=%d body=%s", status, raw)
	}
	var cancelOut struct {
		CancelledTasks int `json:"cancelled_tasks"`
	}
	if err := json.Unmarshal(raw, &cancelOut); err != nil || cancelOut.CancelledTasks != 1 {
		t.Fatalf("cancel body=%s err=%v", raw, err)
	}
	task := env.storeTask(taskID)
	if task.State != domain.TaskCancelled || task.StateReason == "" {
		t.Fatalf("task after cancel = %+v", task)
	}
	attempts := env.attempts(taskID)
	if len(attempts) != 1 || attempts[0].State != domain.AttemptLost || attempts[0].FinishedAt == nil {
		t.Fatalf("attempts after cancel = %+v", attempts)
	}
	attemptID := attempts[0].ID
	testutil.Eventually(t, 3*time.Second, func() bool {
		sess, ok := rt.Session(sub.SessionID)
		return rt.CancelCalls() >= 1 && ok && sess.Status == "cancelled"
	})
	after, _, err := env.db.ListTaskEvents(ctx, taskIDDomain, 0, 500)
	if err != nil {
		t.Fatalf("ListTaskEvents after cancel: %v", err)
	}
	if len(after) != 1 || after[0].Seq != watermark+1 || after[0].Type != domain.EventTaskCancelled {
		t.Fatalf("events after cancel = %+v, want one task.cancelled at seq %d", after, watermark+1)
	}
	lastSeq := watermark + 1

	eventsPath := "/v1/tasks/" + taskID + "/events"
	assertReplay := func(name string, headers map[string]string, path string, wantTruncated bool, wantBody []string, wantAbsent []string) {
		t.Helper()
		status, hdr, stream := w35Do(env, http.MethodGet, path, "", headers)
		if status != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", name, status, stream)
		}
		if !strings.HasPrefix(hdr.Get("Content-Type"), "text/event-stream") {
			t.Fatalf("%s content-type=%q", name, hdr.Get("Content-Type"))
		}
		gotTrunc := hdr.Get("X-Fleet-Replay-Truncated")
		if wantTruncated && gotTrunc != "true" {
			t.Fatalf("%s X-Fleet-Replay-Truncated=%q, want true; body=%s", name, gotTrunc, stream)
		}
		if !wantTruncated && gotTrunc != "" {
			t.Fatalf("%s X-Fleet-Replay-Truncated=%q, want absent; body=%s", name, gotTrunc, stream)
		}
		for _, want := range wantBody {
			if !strings.Contains(string(stream), want) {
				t.Fatalf("%s SSE missing %q: %s", name, want, stream)
			}
		}
		for _, absent := range wantAbsent {
			if strings.Contains(string(stream), absent) {
				t.Fatalf("%s SSE unexpectedly contains %q: %s", name, absent, stream)
			}
		}
	}

	// Cursor 0 (no header, no query) lost events 1..watermark: truncated, only
	// the newly appended task.cancelled survives.
	assertReplay("no cursor", nil, eventsPath, true,
		[]string{fmt.Sprintf("id: %d", lastSeq), "event: task.cancelled"},
		[]string{"event: task.created", "event: task.running"})
	// ?after=1 uses the same cursor parsing and truncation rule.
	assertReplay("after query below watermark", nil, eventsPath+"?after=1", true,
		[]string{fmt.Sprintf("id: %d", lastSeq), "event: task.cancelled"}, nil)
	// Cursor exactly at the watermark has no lost events after it.
	assertReplay("Last-Event-ID at watermark", map[string]string{"Last-Event-ID": fmt.Sprintf("%d", watermark)},
		eventsPath, false, []string{fmt.Sprintf("id: %d", lastSeq), "event: task.cancelled"}, nil)
	// A Last-Event-ID header takes precedence over ?after=; both ways are accepted.
	assertReplay("header wins over query", map[string]string{"Last-Event-ID": fmt.Sprintf("%d", watermark)},
		eventsPath+"?after=0", false, []string{"event: task.cancelled"}, nil)
	// Cursor at the appended event leaves nothing to replay; terminal stream closes.
	assertReplay("cursor at last event", map[string]string{"Last-Event-ID": fmt.Sprintf("%d", lastSeq)},
		eventsPath, false, nil, []string{"event: task.cancelled"})

	// Invalid cursors are rejected before any stream headers are written.
	for _, tc := range []struct {
		name    string
		path    string
		headers map[string]string
	}{
		{"negative header", eventsPath, map[string]string{"Last-Event-ID": "-1"}},
		{"non-numeric header", eventsPath, map[string]string{"Last-Event-ID": "nope"}},
		{"non-numeric query", eventsPath + "?after=abc", nil},
	} {
		status, _, body := w35Do(env, http.MethodGet, tc.path, "", tc.headers)
		if status != http.StatusBadRequest || decodeWireError(t, body).Error.Code != "invalid_request" {
			t.Fatalf("%s status=%d body=%s", tc.name, status, body)
		}
	}

	// Watermarks are per task: an unrelated task with no pruning keeps a
	// complete replay and no truncation header.
	otherID := env.createTaskOK(`{"goal":"unpruned task","capabilities":{"required":{"nonexistent":"yes"}}}`, nil)
	status, raw = env.do(http.MethodPost, "/v1/tasks/"+otherID+"/cancel", "", nil)
	if status != http.StatusAccepted {
		t.Fatalf("other cancel status=%d body=%s", status, raw)
	}
	if seq, err := env.db.TaskEventPrunedThroughSeq(ctx, domain.TaskID(otherID)); err != nil || seq != 0 {
		t.Fatalf("other task watermark = %d, %v; want 0", seq, err)
	}
	assertReplay("unpruned task", nil, "/v1/tasks/"+otherID+"/events", false,
		[]string{"id: 1", "event: task.created", "event: task.cancelled"}, nil)

	// Duplicate cancel is a 200 no-op; a late result report for the lost
	// attempt is an idempotent 200 and does not mutate the cancelled task.
	status, raw = env.do(http.MethodPost, "/v1/tasks/"+taskID+"/cancel", "", nil)
	if status != http.StatusOK {
		t.Fatalf("second cancel status=%d body=%s", status, raw)
	}
	if err := json.Unmarshal(raw, &cancelOut); err != nil || cancelOut.CancelledTasks != 0 {
		t.Fatalf("second cancel body=%s err=%v", raw, err)
	}
	versionBefore := env.storeTask(taskID).Version
	status, raw = env.do(http.MethodPost,
		"/v1/tasks/"+taskID+"/attempts/"+string(attemptID)+"/result",
		`{"status":"succeeded","summary":"late result"}`, nil)
	if status != http.StatusOK {
		t.Fatalf("late result status=%d body=%s", status, raw)
	}
	var late taskViewForAcceptance
	if err := json.Unmarshal(raw, &late); err != nil {
		t.Fatalf("decode late result: %v body=%s", err, raw)
	}
	if late.Task.State != domain.TaskCancelled || late.Task.Version != versionBefore {
		t.Fatalf("late result mutated task: %+v", late.Task)
	}
	status, raw = env.do(http.MethodPost, "/v1/tasks/"+taskID+"/retry", "", nil)
	if status != http.StatusConflict || decodeWireError(t, raw).Error.Code != "invalid_transition" {
		t.Fatalf("retry cancelled status=%d body=%s", status, raw)
	}
}

// TestE2EAcceptanceW35InputValidationRetryResultAndPagination covers the
// remaining chain links on a live control plane: strict input validation,
// retry dispatch preserving inputs, JSON result extraction with sanitized
// artifacts on the winning attempt, and paginated task/artifact read APIs.
func TestE2EAcceptanceW35InputValidationRetryResultAndPagination(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.retryBase = 2 * time.Millisecond
	})

	// Invalid inputs are rejected before a task row is created.
	invalidInputs := []string{
		`{"goal":"bad inputs","inputs":[{"uri":"ftp://example.com/x"}]}`,
		`{"goal":"bad inputs","inputs":[{"uri":"file:///tmp/a b"}]}`,
		`{"goal":"bad inputs","inputs":[{"uri":"file:///tmp/dup"},{"uri":"file:///tmp/dup"}]}`,
		`{"goal":"bad inputs","inputs":[{"uri":""}]}`,
		`{"goal":"bad inputs","inputs":[{"uri":"file:///tmp/x","kind":"` + strings.Repeat("k", 33) + `"}]}`,
	}
	for _, payload := range invalidInputs {
		status, raw := env.do(http.MethodPost, "/v1/tasks", payload, nil)
		if status != http.StatusBadRequest || decodeWireError(t, raw).Error.Code != "invalid_request" {
			t.Fatalf("invalid inputs status=%d body=%s payload=%s", status, raw, payload)
		}
	}
	status, listRaw := env.do(http.MethodGet, "/v1/tasks", "", nil)
	if status != http.StatusOK {
		t.Fatalf("list after invalid inputs status=%d body=%s", status, listRaw)
	}
	var emptyList struct {
		Tasks []map[string]any `json:"tasks"`
	}
	if err := json.Unmarshal(listRaw, &emptyList); err != nil || len(emptyList.Tasks) != 0 {
		t.Fatalf("invalid input requests created tasks: %s err=%v", listRaw, err)
	}

	body := `{
		"goal": "retry with the same attached references",
		"acceptance": "second attempt succeeds and emits artifacts",
		"inputs": [
			{"uri": "file:///tmp/w35/retry-spec.md", "metadata": {"role": "spec"}},
			{"kind": "url", "uri": "https://example.com/w35/retry-context", "sha256": "cafe", "size": 12}
		],
		"capabilities": {"required": {"os": "linux"}},
		"max_attempts": 2,
		"timeout": "10s",
		"result_format": "json",
		"metadata": {"model": "gpt-test", "workspace": "/workspace/e2e", "issuer": "spoofed"}
	}`
	headers := map[string]string{"Idempotency-Key": "w35-retry-1", "X-Fleet-Issuer": "ci"}
	status, created := env.postTask(body, headers)
	if status != http.StatusCreated || created.ID == "" || created.Issuer != "ci" {
		t.Fatalf("create status=%d task=%+v", status, created)
	}
	taskID := created.ID

	first := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	if first.IdempotencyKey != "fleet-"+taskID+"-attempt-1-turn" {
		t.Fatalf("first turn idempotency key = %q", first.IdempotencyKey)
	}
	for _, want := range []string{"file:///tmp/w35/retry-spec.md", "https://example.com/w35/retry-context"} {
		if !strings.Contains(first.Input, want) {
			t.Fatalf("first turn input missing %q: %q", want, first.Input)
		}
	}
	if !rt.CompleteTurn(first.SessionID, first.Turn.ID, "failed", "error", "provider_overloaded", "upstream busy", "") {
		t.Fatal("complete first turn failed")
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
	if second.IdempotencyKey != "fleet-"+taskID+"-attempt-2-turn" {
		t.Fatalf("second turn idempotency key = %q", second.IdempotencyKey)
	}
	for _, want := range []string{"file:///tmp/w35/retry-spec.md", "https://example.com/w35/retry-context"} {
		if !strings.Contains(second.Input, want) {
			t.Fatalf("retry turn input missing %q: %q", want, second.Input)
		}
	}
	answer := "done\n```json\n{\"ok\":true,\"artifacts\":[" +
		"{\"kind\":\"file\",\"uri\":\"file:///tmp/w35/result-a\",\"sha256\":\"abcd\",\"size\":4}," +
		"{\"kind\":\"url\",\"uri\":\"https://example.com/w35/result-b\"}," +
		"{\"kind\":\"evil\",\"uri\":\"ftp://example.com/w35/skip\"}]}\n```"
	if !rt.CompleteTurn(second.SessionID, second.Turn.ID, "completed", "stop", "", "", answer) {
		t.Fatal("complete second turn failed")
	}

	task := env.waitTask(taskID, 4*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Result == nil || task.Result.Attempt != 2 || task.Result.Status != domain.ResultSucceeded {
		t.Fatalf("task result = %+v", task.Result)
	}
	if !json.Valid(task.Result.Output) || !strings.Contains(string(task.Result.Output), "file:///tmp/w35/result-a") {
		t.Fatalf("task result output = %s", task.Result.Output)
	}
	detail := env.getTask(taskID)
	if len(detail.Task.Inputs) != 2 || detail.Task.Inputs[0].URI != "file:///tmp/w35/retry-spec.md" ||
		detail.Task.Inputs[1].SHA256 != "cafe" || detail.Task.Metadata["issuer"] != "" {
		t.Fatalf("task detail after retry = %+v", detail.Task)
	}
	if len(detail.Attempts) != 2 ||
		detail.Attempts[0].State != domain.AttemptFailed ||
		detail.Attempts[0].Error == nil || detail.Attempts[0].Error.Code != "provider_overloaded" ||
		detail.Attempts[1].State != domain.AttemptSucceeded {
		t.Fatalf("attempts after retry = %+v", detail.Attempts)
	}
	winningAttemptID := detail.Attempts[1].ID

	// Artifact listing is scoped to the task, sanitized, and cursor-paginated.
	type artifactPage struct {
		TaskID    string `json:"task_id"`
		Artifacts []struct {
			ID        string            `json:"id"`
			TaskID    string            `json:"task_id"`
			AttemptID string            `json:"attempt_id"`
			Kind      string            `json:"kind"`
			URI       string            `json:"uri"`
			SHA256    string            `json:"sha256"`
			Size      int64             `json:"size"`
			Verified  bool              `json:"verified"`
			Metadata  map[string]string `json:"metadata"`
		} `json:"artifacts"`
		NextAfter *string `json:"next_after"`
	}
	fetchArtifacts := func(query string) artifactPage {
		t.Helper()
		status, raw := env.do(http.MethodGet, "/v1/tasks/"+taskID+"/artifacts"+query, "", nil)
		if status != http.StatusOK {
			t.Fatalf("artifacts%s status=%d body=%s", query, status, raw)
		}
		var out artifactPage
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode artifacts%s: %v", query, err)
		}
		if out.NextAfter == nil {
			t.Fatalf("artifacts%s missing next_after: %s", query, raw)
		}
		return out
	}
	all := fetchArtifacts("")
	if all.TaskID != taskID || len(all.Artifacts) != 2 || *all.NextAfter != "" {
		t.Fatalf("artifact page = %+v", all)
	}
	for _, a := range all.Artifacts {
		if a.TaskID != taskID || a.AttemptID != winningAttemptID || a.Verified ||
			a.Metadata["unverified"] != "true" || a.URI == "ftp://example.com/w35/skip" {
			t.Fatalf("artifact view = %+v", a)
		}
	}
	page1 := fetchArtifacts("?limit=1")
	if len(page1.Artifacts) != 1 || *page1.NextAfter != page1.Artifacts[0].ID {
		t.Fatalf("first artifact page = %+v", page1)
	}
	page2 := fetchArtifacts("?limit=1&after=" + url.QueryEscape(*page1.NextAfter))
	if len(page2.Artifacts) != 1 || *page2.NextAfter != "" ||
		page2.Artifacts[0].ID == page1.Artifacts[0].ID {
		t.Fatalf("second artifact page = %+v", page2)
	}
	status, raw := env.do(http.MethodGet, "/v1/tasks/"+taskID+"/artifacts?after=art_missing", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, raw).Error.Code != "invalid_cursor" {
		t.Fatalf("artifact bad cursor status=%d body=%s", status, raw)
	}
	status, raw = env.do(http.MethodGet, "/v1/tasks/"+taskID+"/artifacts?limit=0", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, raw).Error.Code != "invalid_request" {
		t.Fatalf("artifact bad limit status=%d body=%s", status, raw)
	}

	// Task list pagination respects filters and rejects bad cursors/limits.
	for i := 0; i < 4; i++ {
		env.createTaskOK(fmt.Sprintf(
			`{"goal":"w35 page task %d","capabilities":{"required":{"nonexistent":"yes"}}}`,
			i), map[string]string{"X-Fleet-Issuer": "w35-page"})
	}
	type taskPage struct {
		Tasks []struct {
			ID     string `json:"id"`
			Issuer string `json:"issuer"`
			State  string `json:"state"`
		} `json:"tasks"`
		NextAfter string `json:"next_after"`
	}
	seen := map[string]bool{}
	after := ""
	pages := 0
	for {
		q := "?issuer=w35-page&state=queued&limit=2"
		if after != "" {
			q += "&after=" + url.QueryEscape(after)
		}
		status, raw := env.do(http.MethodGet, "/v1/tasks"+q, "", nil)
		if status != http.StatusOK {
			t.Fatalf("tasks%s status=%d body=%s", q, status, raw)
		}
		var page taskPage
		if err := json.Unmarshal(raw, &page); err != nil {
			t.Fatalf("decode tasks%s: %v", q, err)
		}
		pages++
		for _, item := range page.Tasks {
			if item.Issuer != "w35-page" || item.State != "queued" {
				t.Fatalf("filter leaked task %+v", item)
			}
			if seen[item.ID] {
				t.Fatalf("duplicate task %s across pages", item.ID)
			}
			seen[item.ID] = true
		}
		if page.NextAfter == "" {
			break
		}
		after = page.NextAfter
		if pages > 5 {
			t.Fatalf("task pagination did not terminate: %v", seen)
		}
	}
	if len(seen) != 4 || pages != 2 {
		t.Fatalf("task pagination unique=%d pages=%d, want 4/2", len(seen), pages)
	}
	status, raw = env.do(http.MethodGet, "/v1/tasks?after=tsk_missing", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, raw).Error.Code != "invalid_cursor" {
		t.Fatalf("tasks bad cursor status=%d body=%s", status, raw)
	}
	status, raw = env.do(http.MethodGet, "/v1/tasks?state=exploded", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, raw).Error.Code != "invalid_request" {
		t.Fatalf("tasks bad state status=%d body=%s", status, raw)
	}
	status, raw = env.do(http.MethodGet, "/v1/tasks?limit=0", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, raw).Error.Code != "invalid_request" {
		t.Fatalf("tasks bad limit status=%d body=%s", status, raw)
	}

	// Audit chain remains verifiable after the full create/retry/cancel-free flow.
	status, raw = env.do(http.MethodGet, "/v1/audit/verify", "", nil)
	if status != http.StatusOK {
		t.Fatalf("audit verify status=%d body=%s", status, raw)
	}
	var verify struct {
		OK     bool  `json:"ok"`
		Events int64 `json:"events"`
	}
	if err := json.Unmarshal(raw, &verify); err != nil || !verify.OK || verify.Events == 0 {
		t.Fatalf("audit verify = %s err=%v", raw, err)
	}
}
