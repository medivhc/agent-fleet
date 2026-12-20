package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// wireError mirrors the §12.1 error envelope for acceptance assertions.
type wireError struct {
	Error struct {
		Code      string `json:"code"`
		Message   string `json:"message"`
		Retryable bool   `json:"retryable"`
	} `json:"error"`
}

func decodeWireError(t *testing.T, raw []byte) wireError {
	t.Helper()
	var env wireError
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("decode error envelope %q: %v", raw, err)
	}
	if env.Error.Code == "" || env.Error.Message == "" {
		t.Fatalf("incomplete error envelope: %s", raw)
	}
	return env
}

// TestE2EAcceptanceInputDispatchResultAndPagination walks the full task chain
// from submission through dispatch, result callback and paginated read APIs:
//
//	POST /v1/tasks (inputs + Idempotency-Key)
//	→ scheduler claim/dispatch to a real HTTP fake runtime
//	→ POST /v1/tasks/{id}/attempts/{attempt_id}/result (artifacts/usage)
//	→ GET task/attempts/events/artifacts/tasks/audit pagination
func TestE2EAcceptanceInputDispatchResultAndPagination(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})

	body := `{
		"goal": "summarize the attached references",
		"acceptance": "both inputs are mentioned",
		"inputs": [
			{"uri": "file:///tmp/accept/spec.md", "metadata": {"role": "spec"}},
			{"kind": "url", "uri": "https://example.com/context", "sha256": "cafe", "size": 12}
		],
		"capabilities": {"required": {"os": "linux"}},
		"max_attempts": 2,
		"timeout": "5s",
		"result_format": "text",
		"metadata": {"model": "gpt-test", "workspace": "/workspace/e2e", "issuer": "spoofed"}
	}`
	headers := map[string]string{"Idempotency-Key": "accept-1", "X-Fleet-Issuer": "ci"}

	status, created := env.postTask(body, headers)
	if status != http.StatusCreated || created.ID == "" || created.State != "queued" || created.Issuer != "ci" {
		t.Fatalf("create status=%d task=%+v", status, created)
	}
	taskID := created.ID

	// Idempotent replay returns the same task; a different body conflicts.
	replayStatus, replay := env.postTask(body, headers)
	if replayStatus != http.StatusOK || replay.ID != taskID {
		t.Fatalf("idempotent replay status=%d task=%+v, want 200/%s", replayStatus, replay, taskID)
	}
	conflictStatus, conflictRaw := env.do(http.MethodPost, "/v1/tasks", `{"goal":"different"}`, headers)
	if conflictStatus != http.StatusConflict || decodeWireError(t, conflictRaw).Error.Code != "idempotency_conflict" {
		t.Fatalf("idempotency conflict status=%d body=%s", conflictStatus, conflictRaw)
	}

	// Inputs are persisted normalized and exposed on the detail view.
	detail := env.getTask(taskID)
	if len(detail.Task.Inputs) != 2 ||
		detail.Task.Inputs[0].Kind != "file" ||
		detail.Task.Inputs[0].URI != "file:///tmp/accept/spec.md" ||
		detail.Task.Inputs[0].Metadata["role"] != "spec" ||
		detail.Task.Inputs[1].Kind != "url" ||
		detail.Task.Inputs[1].URI != "https://example.com/context" ||
		detail.Task.Inputs[1].SHA256 != "cafe" ||
		detail.Task.Inputs[1].Size != 12 {
		t.Fatalf("normalized inputs = %+v", detail.Task.Inputs)
	}
	if detail.Task.Metadata["issuer"] != "" {
		t.Fatalf("body metadata.issuer leaked: %+v", detail.Task.Metadata)
	}

	// Dispatch reaches the runtime with the same input references.
	submitted := env.waitSubmitted(rt, 1, 3*time.Second)
	if len(submitted) != 1 {
		t.Fatalf("submitted turns = %d, want 1", len(submitted))
	}
	sub := submitted[0]
	if sub.IdempotencyKey != "fleet-"+taskID+"-attempt-1-turn" {
		t.Fatalf("turn idempotency key = %q", sub.IdempotencyKey)
	}
	for _, want := range []string{
		"任务目标：summarize the attached references",
		"验收标准：both inputs are mentioned",
		"输入：",
		"file:///tmp/accept/spec.md",
		"https://example.com/context",
	} {
		if !strings.Contains(sub.Input, want) {
			t.Fatalf("turn input missing %q: %q", want, sub.Input)
		}
	}
	running := env.waitTask(taskID, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	if running.Attempts != 1 || running.AssignedNode == nil || *running.AssignedNode != "node-a" {
		t.Fatalf("running task = %+v", running)
	}
	status, attemptsRaw := env.do(http.MethodGet, "/v1/tasks/"+taskID+"/attempts", "", nil)
	if status != http.StatusOK {
		t.Fatalf("attempts status=%d body=%s", status, attemptsRaw)
	}
	var attemptsOut struct {
		Attempts []attemptDetail `json:"attempts"`
	}
	if err := json.Unmarshal(attemptsRaw, &attemptsOut); err != nil {
		t.Fatalf("decode attempts: %v", err)
	}
	if len(attemptsOut.Attempts) != 1 || attemptsOut.Attempts[0].State != domain.AttemptRunning ||
		attemptsOut.Attempts[0].NodeID != "node-a" || attemptsOut.Attempts[0].RuntimeSessionID == "" {
		t.Fatalf("attempts = %+v", attemptsOut.Attempts)
	}
	attemptID := attemptsOut.Attempts[0].ID

	// Node/dispatcher result callback: sanitize artifacts, record usage and
	// finish the attempt/task exactly once.
	report := fmt.Sprintf(`{
		"status": "succeeded",
		"summary": "acceptance callback ok",
		"output": {"ok": true},
		"artifacts": [
			{"kind": "file", "uri": "file:///tmp/accept/out.json", "sha256": "abcd", "size": 9, "metadata": {"source": "agent"}},
			{"kind": "url", "uri": "https://example.com/report"},
			{"kind": "evil", "uri": "ftp://example.com/dropped"},
			{"kind": "file", "uri": "file:///tmp/accept/out.json"}
		],
		"usage": {"prompt_tokens": 7, "completion_tokens": 5, "total_tokens": 12, "cost_usd": 0.01},
		"session_id": %q,
		"turn_id": %q
	}`, sub.SessionID, sub.Turn.ID)
	status, raw := env.do(http.MethodPost,
		"/v1/tasks/"+taskID+"/attempts/"+attemptID+"/result", report, nil)
	if status != http.StatusOK {
		t.Fatalf("result callback status=%d body=%s", status, raw)
	}
	var reportedTask taskViewForAcceptance
	if err := json.Unmarshal(raw, &reportedTask); err != nil {
		t.Fatalf("decode reported task: %v body=%s", err, raw)
	}
	if reportedTask.Task.State != domain.TaskSucceeded || reportedTask.Task.Result == nil ||
		reportedTask.Task.Result.Summary != "acceptance callback ok" {
		t.Fatalf("reported task = %+v", reportedTask.Task)
	}
	if reportedTask.Task.Result.Usage.TotalTokens != 12 || reportedTask.Task.Result.Usage.CostUSD != 0.01 {
		t.Fatalf("reported usage = %+v", reportedTask.Task.Result.Usage)
	}
	firstVersion := reportedTask.Task.Version

	// Duplicate callback is idempotent; malformed input and unknown/mismatched
	// attempt ids are rejected without mutating the task.
	status, replayRaw := env.do(http.MethodPost,
		"/v1/tasks/"+taskID+"/attempts/"+attemptID+"/result", report, nil)
	if status != http.StatusOK {
		t.Fatalf("duplicate callback status=%d body=%s", status, replayRaw)
	}
	var replayTask taskViewForAcceptance
	if err := json.Unmarshal(replayRaw, &replayTask); err != nil {
		t.Fatalf("decode duplicate callback: %v", err)
	}
	if replayTask.Task.Version != firstVersion || replayTask.Task.State != domain.TaskSucceeded {
		t.Fatalf("duplicate callback mutated task: version=%d state=%s", replayTask.Task.Version, replayTask.Task.State)
	}

	status, badStatusRaw := env.do(http.MethodPost,
		"/v1/tasks/"+taskID+"/attempts/"+attemptID+"/result", `{"status":"exploded"}`, nil)
	if status != http.StatusBadRequest || decodeWireError(t, badStatusRaw).Error.Code != "invalid_request" {
		t.Fatalf("invalid status callback status=%d body=%s", status, badStatusRaw)
	}
	status, missingRaw := env.do(http.MethodPost,
		"/v1/tasks/"+taskID+"/attempts/att_missing/result", `{"status":"succeeded"}`, nil)
	if status != http.StatusNotFound || decodeWireError(t, missingRaw).Error.Code != "attempt_not_found" {
		t.Fatalf("missing attempt callback status=%d body=%s", status, missingRaw)
	}

	otherID := env.createTaskOK(`{"goal":"other task"}`, nil)
	status, mismatchRaw := env.do(http.MethodPost,
		"/v1/tasks/"+otherID+"/attempts/"+attemptID+"/result", `{"status":"succeeded","summary":"wrong task"}`, nil)
	if status != http.StatusNotFound || decodeWireError(t, mismatchRaw).Error.Code != "attempt_not_found" {
		t.Fatalf("cross-task attempt callback status=%d body=%s", status, mismatchRaw)
	}
	if other := env.storeTask(otherID); other.State == domain.TaskSucceeded || other.Result != nil {
		t.Fatalf("cross-task callback mutated task %s: %+v", otherID, other)
	}

	// Detail view reflects the committed result and normalized inputs.
	detail = env.getTask(taskID)
	if detail.Task.State != domain.TaskSucceeded || detail.Task.Result == nil ||
		detail.Task.Result.Summary != "acceptance callback ok" ||
		len(detail.Task.Inputs) != 2 || len(detail.Attempts) != 1 ||
		detail.Attempts[0].State != domain.AttemptSucceeded ||
		detail.Attempts[0].Result == nil || detail.Attempts[0].Result.Summary != "acceptance callback ok" {
		t.Fatalf("task detail after callback = %+v", detail)
	}

	// Artifact listing: sanitized rows, stable cursor, always-present
	// next_after, and error codes for bad cursors/limits.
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
			t.Fatalf("decode artifacts%s: %v", err, raw)
		}
		if out.NextAfter == nil {
			t.Fatalf("artifacts%s response missing next_after: %s", query, raw)
		}
		return out
	}
	all := fetchArtifacts("")
	if all.TaskID != taskID || len(all.Artifacts) != 2 || *all.NextAfter != "" {
		t.Fatalf("artifact page = %+v", all)
	}
	var fileArtifact int = -1
	for i, a := range all.Artifacts {
		if a.URI == "ftp://example.com/dropped" {
			t.Fatalf("disallowed artifact persisted: %+v", a)
		}
		if a.TaskID != taskID || a.AttemptID != attemptID || a.ID == "" || a.Verified {
			t.Fatalf("artifact view = %+v", a)
		}
		if a.Metadata["unverified"] != "true" {
			t.Fatalf("artifact metadata unverified missing: %+v", a.Metadata)
		}
		if a.URI == "file:///tmp/accept/out.json" {
			fileArtifact = i
		}
	}
	if fileArtifact < 0 {
		t.Fatalf("file artifact missing: %+v", all.Artifacts)
	}
	if got := all.Artifacts[fileArtifact]; got.SHA256 != "abcd" || got.Size != 9 || got.Kind != "file" ||
		got.Metadata["source"] != "agent" {
		t.Fatalf("file artifact = %+v", got)
	}

	firstPage := fetchArtifacts("?limit=1")
	if len(firstPage.Artifacts) != 1 || *firstPage.NextAfter != firstPage.Artifacts[0].ID {
		t.Fatalf("first artifact page = %+v", firstPage)
	}
	secondPage := fetchArtifacts("?limit=1&after=" + url.QueryEscape(*firstPage.NextAfter))
	if len(secondPage.Artifacts) != 1 || *secondPage.NextAfter != "" ||
		secondPage.Artifacts[0].ID == firstPage.Artifacts[0].ID {
		t.Fatalf("second artifact page = %+v", secondPage)
	}

	status, badCursorRaw := env.do(http.MethodGet, "/v1/tasks/"+taskID+"/artifacts?after=art_missing", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, badCursorRaw).Error.Code != "invalid_cursor" {
		t.Fatalf("artifact bad cursor status=%d body=%s", status, badCursorRaw)
	}
	status, badLimitRaw := env.do(http.MethodGet, "/v1/tasks/"+taskID+"/artifacts?limit=0", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, badLimitRaw).Error.Code != "invalid_request" {
		t.Fatalf("artifact bad limit status=%d body=%s", status, badLimitRaw)
	}

	// Task list pagination with filters (issuer/state) and invalid query
	// parameters. Seed queued tasks with an unsatisfiable capability so they
	// stay out of the dispatch path.
	for i := 0; i < 4; i++ {
		env.createTaskOK(fmt.Sprintf(
			`{"goal":"page task %d","capabilities":{"required":{"nonexistent":"yes"}}}`,
			i), map[string]string{"X-Fleet-Issuer": "page-ci"})
	}
	type taskPage struct {
		Tasks []struct {
			ID       string `json:"id"`
			Issuer   string `json:"issuer"`
			State    string `json:"state"`
			Attempts int    `json:"attempts"`
		} `json:"tasks"`
		NextAfter string `json:"next_after"`
	}
	fetchTasks := func(query string) taskPage {
		t.Helper()
		status, raw := env.do(http.MethodGet, "/v1/tasks"+query, "", nil)
		if status != http.StatusOK {
			t.Fatalf("tasks%s status=%d body=%s", query, status, raw)
		}
		var out taskPage
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode tasks%s: %v", query, err)
		}
		return out
	}
	seenTasks := map[string]bool{}
	after := ""
	pages := 0
	for {
		q := "?issuer=page-ci&state=queued&limit=2"
		if after != "" {
			q += "&after=" + url.QueryEscape(after)
		}
		page := fetchTasks(q)
		pages++
		for _, item := range page.Tasks {
			if item.Issuer != "page-ci" || item.State != "queued" {
				t.Fatalf("filter leaked task %+v", item)
			}
			if seenTasks[item.ID] {
				t.Fatalf("duplicate task %s across pages", item.ID)
			}
			seenTasks[item.ID] = true
		}
		if page.NextAfter == "" {
			break
		}
		after = page.NextAfter
		if pages > 5 {
			t.Fatalf("task pagination did not terminate: seen=%v", seenTasks)
		}
	}
	if len(seenTasks) != 4 || pages != 2 {
		t.Fatalf("task pagination unique=%d pages=%d, want 4/2", len(seenTasks), pages)
	}
	status, badAfterRaw := env.do(http.MethodGet, "/v1/tasks?after=tsk_missing", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, badAfterRaw).Error.Code != "invalid_cursor" {
		t.Fatalf("tasks bad cursor status=%d body=%s", status, badAfterRaw)
	}
	status, badStateRaw := env.do(http.MethodGet, "/v1/tasks?state=exploded", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, badStateRaw).Error.Code != "invalid_request" {
		t.Fatalf("tasks bad state status=%d body=%s", status, badStateRaw)
	}
	status, badTaskLimitRaw := env.do(http.MethodGet, "/v1/tasks?limit=0", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, badTaskLimitRaw).Error.Code != "invalid_request" {
		t.Fatalf("tasks bad limit status=%d body=%s", status, badTaskLimitRaw)
	}

	// Audit chain verifies and pages by numeric sequence.
	status, verifyRaw := env.do(http.MethodGet, "/v1/audit/verify", "", nil)
	if status != http.StatusOK {
		t.Fatalf("audit verify status=%d body=%s", status, verifyRaw)
	}
	var verify struct {
		OK     bool  `json:"ok"`
		Events int64 `json:"events"`
	}
	if err := json.Unmarshal(verifyRaw, &verify); err != nil || !verify.OK || verify.Events == 0 {
		t.Fatalf("audit verify = %s err=%v", verifyRaw, err)
	}
	type auditPage struct {
		Events []struct {
			Seq    int64           `json:"seq"`
			Action string          `json:"action"`
			Detail json.RawMessage `json:"detail"`
		} `json:"events"`
		NextAfter int64 `json:"next_after"`
	}
	seenSeq := int64(0)
	actions := map[string]bool{}
	auditAfter := int64(0)
	auditPages := 0
	for {
		path := fmt.Sprintf("/v1/audit/events?limit=2&after=%d", auditAfter)
		status, raw := env.do(http.MethodGet, path, "", nil)
		if status != http.StatusOK {
			t.Fatalf("audit events status=%d body=%s", status, raw)
		}
		var page auditPage
		if err := json.Unmarshal(raw, &page); err != nil {
			t.Fatalf("decode audit page: %v body=%s", err, raw)
		}
		for _, ev := range page.Events {
			if ev.Seq <= seenSeq {
				t.Fatalf("audit seq not ascending: %d after %d", ev.Seq, seenSeq)
			}
			seenSeq = ev.Seq
			actions[ev.Action] = true
		}
		auditPages++
		if page.NextAfter <= auditAfter || page.NextAfter >= verify.Events {
			break
		}
		auditAfter = page.NextAfter
		if auditPages > 100 {
			t.Fatalf("audit pagination did not terminate at seq %d/%d", auditAfter, verify.Events)
		}
	}
	if !actions["task.create"] {
		t.Fatalf("audit pages missing task.create: %v", actions)
	}
	status, badAuditRaw := env.do(http.MethodGet, "/v1/audit/events?after=abc", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, badAuditRaw).Error.Code != "invalid_request" {
		t.Fatalf("audit bad after status=%d body=%s", status, badAuditRaw)
	}

	// Task SSE replays the persisted terminal sequence.
	status, stream := env.do(http.MethodGet, "/v1/tasks/"+taskID+"/events", "", nil)
	if status != http.StatusOK {
		t.Fatalf("events status=%d body=%s", status, stream)
	}
	lastPos := -1
	for _, ev := range []string{
		"event: task.created",
		"event: task.routed",
		"event: task.dispatched",
		"event: task.running",
		"event: task.succeeded",
	} {
		pos := strings.Index(string(stream), ev)
		if pos <= lastPos {
			t.Fatalf("SSE missing or out of order at %q:\n%s", ev, stream)
		}
		lastPos = pos
	}
}

// taskViewForAcceptance matches the result callback's {"task": {...}} view.
type taskViewForAcceptance struct {
	Task struct {
		ID      string             `json:"id"`
		State   domain.TaskState   `json:"state"`
		Version int64              `json:"version"`
		Result  *domain.TaskResult `json:"result"`
	} `json:"task"`
}

// TestE2EAcceptanceCancelChain covers concurrent-free cancellation end to end:
// API 202 commits terminal state immediately, runtime receives the background
// cancel, duplicate cancel is a 200 no-op, a late result callback is idempotent,
// and runtime cancel failure is recorded as a cancel_error SSE event.
func TestE2EAcceptanceCancelChain(t *testing.T) {
	t.Run("runtime cancel succeeds", func(t *testing.T) {
		rt := testutil.NewFakeRuntime(t)
		env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})
		taskID := env.createTaskOK(taskBody("", 1, "10s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
		env.waitTask(taskID, 3*time.Second, func(task domain.Task) bool {
			return task.State == domain.TaskRunning
		})
		sub := env.waitSubmitted(rt, 1, 3*time.Second)[0]
		detail := env.getTask(taskID)
		if len(detail.Attempts) != 1 {
			t.Fatalf("attempts = %+v", detail.Attempts)
		}
		attemptID := detail.Attempts[0].ID

		status, raw := env.do(http.MethodPost, "/v1/tasks/"+taskID+"/cancel", "", map[string]string{"X-Fleet-Issuer": "alice"})
		if status != http.StatusAccepted {
			t.Fatalf("cancel status=%d body=%s", status, raw)
		}
		var cancelOut struct {
			CancelledTasks int `json:"cancelled_tasks"`
		}
		if err := json.Unmarshal(raw, &cancelOut); err != nil || cancelOut.CancelledTasks != 1 {
			t.Fatalf("cancel body = %s err=%v", raw, err)
		}
		status, raw = env.do(http.MethodPost, "/v1/tasks/"+taskID+"/cancel", "", nil)
		if status != http.StatusOK {
			t.Fatalf("second cancel status=%d body=%s", status, raw)
		}
		if err := json.Unmarshal(raw, &cancelOut); err != nil || cancelOut.CancelledTasks != 0 {
			t.Fatalf("second cancel body = %s err=%v", raw, err)
		}

		task := env.storeTask(taskID)
		if task.State != domain.TaskCancelled {
			t.Fatalf("task state = %s, want cancelled", task.State)
		}
		attempts := env.attempts(taskID)
		if len(attempts) != 1 || attempts[0].State != domain.AttemptLost || attempts[0].FinishedAt == nil {
			t.Fatalf("attempts after cancel = %+v", attempts)
		}
		testutil.Eventually(t, 3*time.Second, func() bool {
			return rt.CancelCalls() >= 1
		})
		if sess, ok := rt.Session(sub.SessionID); !ok || sess.Status != "cancelled" {
			t.Fatalf("runtime session after cancel = %+v ok=%v", sess, ok)
		}

		// A late terminal callback for the already-lost attempt must not change
		// the cancelled task.
		versionBefore := task.Version
		status, raw = env.do(http.MethodPost,
			"/v1/tasks/"+taskID+"/attempts/"+attemptID+"/result",
			`{"status":"succeeded","summary":"late result"}`, nil)
		if status != http.StatusOK {
			t.Fatalf("late result status=%d body=%s", status, raw)
		}
		var late taskViewForAcceptance
		if err := json.Unmarshal(raw, &late); err != nil {
			t.Fatalf("decode late result: %v body=%s", err, raw)
		}
		if late.Task.State != domain.TaskCancelled || late.Task.Version != versionBefore {
			t.Fatalf("late result changed task: %+v", late.Task)
		}

		status, stream := env.do(http.MethodGet, "/v1/tasks/"+taskID+"/events", "", nil)
		if status != http.StatusOK {
			t.Fatalf("events status=%d body=%s", status, stream)
		}
		if !strings.Contains(string(stream), "event: task.cancelled") {
			t.Fatalf("SSE missing task.cancelled: %s", stream)
		}
		if strings.Contains(string(stream), "event: cancel_error") {
			t.Fatalf("successful runtime cancel wrote cancel_error: %s", stream)
		}

		status, missingRaw := env.do(http.MethodPost, "/v1/tasks/tsk_missing/cancel", "", nil)
		if status != http.StatusNotFound || decodeWireError(t, missingRaw).Error.Code != "task_not_found" {
			t.Fatalf("cancel missing status=%d body=%s", status, missingRaw)
		}
	})

	t.Run("runtime cancel failure records cancel_error", func(t *testing.T) {
		rt := testutil.NewFakeRuntime(t)
		rt.SetFailCancel(true)
		env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})
		taskID := env.createTaskOK(taskBody("", 1, "10s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
		env.waitTask(taskID, 3*time.Second, func(task domain.Task) bool {
			return task.State == domain.TaskRunning
		})
		sub := env.waitSubmitted(rt, 1, 3*time.Second)[0]

		status, raw := env.do(http.MethodPost, "/v1/tasks/"+taskID+"/cancel", "", nil)
		if status != http.StatusAccepted {
			t.Fatalf("cancel status=%d body=%s", status, raw)
		}
		task := env.storeTask(taskID)
		if task.State != domain.TaskCancelled {
			t.Fatalf("task state = %s, want cancelled", task.State)
		}

		var payload struct {
			TaskID    string `json:"task_id"`
			AttemptID string `json:"attempt_id"`
			NodeID    string `json:"node_id"`
			SessionID string `json:"session_id"`
			Error     string `json:"error"`
		}
		testutil.Eventually(t, 3*time.Second, func() bool {
			events, _, err := env.db.ListTaskEvents(context.Background(), domain.TaskID(taskID), 0, 200)
			if err != nil {
				return false
			}
			for _, ev := range events {
				if ev.Type != domain.EventTaskCancelError {
					continue
				}
				if err := json.Unmarshal(ev.Payload, &payload); err != nil {
					t.Fatalf("decode cancel_error payload: %v", err)
				}
				return true
			}
			return false
		})
		if payload.TaskID != taskID || payload.NodeID != "node-a" ||
			payload.SessionID != sub.SessionID || payload.AttemptID == "" ||
			!strings.Contains(payload.Error, "cancel_failed") {
			t.Fatalf("cancel_error payload = %+v", payload)
		}
		if task := env.storeTask(taskID); task.State != domain.TaskCancelled {
			t.Fatalf("task state after cancel_error = %s, want cancelled", task.State)
		}
		status, stream := env.do(http.MethodGet, "/v1/tasks/"+taskID+"/events", "", nil)
		if status != http.StatusOK ||
			!strings.Contains(string(stream), "event: task.cancelled") ||
			!strings.Contains(string(stream), "event: cancel_error") {
			t.Fatalf("SSE missing cancel events status=%d body=%s", status, stream)
		}
	})
}
