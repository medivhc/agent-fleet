package e2e

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/obs"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// w36Metrics reuses the shared acceptance envelope helper while keeping the
// call sites explicit: scrape GET /v1/metrics through the live HTTP handler.
func w36Metrics(t *testing.T, e *env) string {
	t.Helper()
	status, _, body := w35Do(e, http.MethodGet, "/v1/metrics", "", nil)
	if status != http.StatusOK {
		t.Fatalf("GET /v1/metrics status=%d body=%s", status, body)
	}
	return string(body)
}

// TestE2EAcceptanceW36FullChainAndAuditHealth walks the complete product chain
// on the latest origin/main, including the W-35 audit-chain startup/verify
// visibility added on top of W-34:
//
//	POST /v1/tasks (inputs + Idempotency-Key)
//	→ dispatch/retry → cancel → result callback → artifacts/usage
//	→ tasks/artifacts/audit pagination
//	→ GET /v1/audit/verify + GET /v1/metrics fleet_audit_chain_ok
//	→ out-of-band audit tamper still reports ok=false and flips the gauge to 0
func TestE2EAcceptanceW36FullChainAndAuditHealth(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	metrics := obs.NewPrometheusMetrics()
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.metrics = metrics
		o.retryBase = 2 * time.Millisecond
	})

	// A: input validation, idempotency, dispatch and the cancellation chain.
	bodyA := `{
		"goal": "acceptance w36 cancel chain",
		"acceptance": "inputs are carried and cancel commits immediately",
		"inputs": [
			{"uri": "file:///tmp/w36/spec.md", "metadata": {"role": "spec"}},
			{"kind": "url", "uri": "https://example.com/w36/context", "sha256": "beef", "size": 7}
		],
		"capabilities": {"required": {"os": "linux"}},
		"max_attempts": 1,
		"timeout": "10s",
		"result_format": "text",
		"metadata": {"model": "gpt-test", "workspace": "/workspace/e2e", "issuer": "spoofed"}
	}`
	headersA := map[string]string{"Idempotency-Key": "w36-cancel-1", "X-Fleet-Issuer": "ci"}
	status, createdA := env.postTask(bodyA, headersA)
	if status != http.StatusCreated || createdA.ID == "" || createdA.State != "queued" || createdA.Issuer != "ci" {
		t.Fatalf("create A status=%d task=%+v", status, createdA)
	}
	taskA := createdA.ID
	if replayStatus, replay := env.postTask(bodyA, headersA); replayStatus != http.StatusOK || replay.ID != taskA {
		t.Fatalf("idempotent replay A status=%d task=%+v", replayStatus, replay)
	}
	status, raw := env.do(http.MethodPost, "/v1/tasks", `{"goal":"different w36"}`, headersA)
	if status != http.StatusConflict || decodeWireError(t, raw).Error.Code != "idempotency_conflict" {
		t.Fatalf("idempotency conflict A status=%d body=%s", status, raw)
	}
	detailA := env.getTask(taskA)
	if len(detailA.Task.Inputs) != 2 ||
		detailA.Task.Inputs[0].Kind != "file" ||
		detailA.Task.Inputs[0].URI != "file:///tmp/w36/spec.md" ||
		detailA.Task.Inputs[0].Metadata["role"] != "spec" ||
		detailA.Task.Inputs[1].Kind != "url" ||
		detailA.Task.Inputs[1].URI != "https://example.com/w36/context" ||
		detailA.Task.Inputs[1].SHA256 != "beef" || detailA.Task.Inputs[1].Size != 7 {
		t.Fatalf("normalized inputs A = %+v", detailA.Task.Inputs)
	}
	if detailA.Task.Metadata["issuer"] != "" {
		t.Fatalf("body metadata.issuer leaked A: %+v", detailA.Task.Metadata)
	}
	firstA := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	if firstA.IdempotencyKey != "fleet-"+taskA+"-attempt-1-turn" {
		t.Fatalf("turn idempotency key A = %q", firstA.IdempotencyKey)
	}
	for _, want := range []string{"输入：", "file:///tmp/w36/spec.md", "https://example.com/w36/context"} {
		if !strings.Contains(firstA.Input, want) {
			t.Fatalf("turn input A missing %q: %q", want, firstA.Input)
		}
	}
	env.waitTask(taskA, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	status, raw = env.do(http.MethodPost, "/v1/tasks/"+taskA+"/cancel", "", map[string]string{"X-Fleet-Issuer": "alice"})
	if status != http.StatusAccepted {
		t.Fatalf("cancel A status=%d body=%s", status, raw)
	}
	var cancelOut struct {
		CancelledTasks int `json:"cancelled_tasks"`
	}
	if err := json.Unmarshal(raw, &cancelOut); err != nil || cancelOut.CancelledTasks != 1 {
		t.Fatalf("cancel A body=%s err=%v", raw, err)
	}
	task := env.storeTask(taskA)
	if task.State != domain.TaskCancelled {
		t.Fatalf("task A state = %s, want cancelled", task.State)
	}
	attemptsA := env.attempts(taskA)
	if len(attemptsA) != 1 || attemptsA[0].State != domain.AttemptLost || attemptsA[0].FinishedAt == nil {
		t.Fatalf("attempts A after cancel = %+v", attemptsA)
	}
	testutil.Eventually(t, 3*time.Second, func() bool {
		sess, ok := rt.Session(firstA.SessionID)
		return rt.CancelCalls() >= 1 && ok && sess.Status == "cancelled"
	})
	versionBefore := task.Version
	status, raw = env.do(http.MethodPost,
		"/v1/tasks/"+taskA+"/attempts/"+string(attemptsA[0].ID)+"/result",
		`{"status":"succeeded","summary":"late result"}`, nil)
	if status != http.StatusOK {
		t.Fatalf("late result A status=%d body=%s", status, raw)
	}
	var late taskViewForAcceptance
	if err := json.Unmarshal(raw, &late); err != nil {
		t.Fatalf("decode late result A: %v body=%s", err, raw)
	}
	if late.Task.State != domain.TaskCancelled || late.Task.Version != versionBefore {
		t.Fatalf("late result changed cancelled task A: %+v", late.Task)
	}
	status, raw = env.do(http.MethodPost, "/v1/tasks/"+taskA+"/cancel", "", nil)
	if status != http.StatusOK {
		t.Fatalf("second cancel A status=%d body=%s", status, raw)
	}
	if err := json.Unmarshal(raw, &cancelOut); err != nil || cancelOut.CancelledTasks != 0 {
		t.Fatalf("second cancel A body=%s err=%v", raw, err)
	}
	status, raw = env.do(http.MethodPost, "/v1/tasks/"+taskA+"/retry", "", nil)
	if status != http.StatusConflict || decodeWireError(t, raw).Error.Code != "invalid_transition" {
		t.Fatalf("retry cancelled A status=%d body=%s", status, raw)
	}

	// B: inputs retained across retry; json result extraction and artifacts.
	bodyB := `{
		"goal": "acceptance w36 retry and result",
		"acceptance": "second attempt wins and artifacts are sanitized",
		"inputs": [
			{"uri": "file:///tmp/w36/retry-spec.md", "metadata": {"role": "spec"}},
			{"kind": "url", "uri": "https://example.com/w36/retry-context", "sha256": "cafe", "size": 12}
		],
		"capabilities": {"required": {"os": "linux"}},
		"max_attempts": 2,
		"timeout": "10s",
		"result_format": "json",
		"metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
	}`
	status, createdB := env.postTask(bodyB, map[string]string{"Idempotency-Key": "w36-retry-1", "X-Fleet-Issuer": "ci"})
	if status != http.StatusCreated || createdB.ID == "" {
		t.Fatalf("create B status=%d task=%+v", status, createdB)
	}
	taskB := createdB.ID
	firstB := env.waitSubmitted(rt, 2, 3*time.Second)[1]
	if firstB.IdempotencyKey != "fleet-"+taskB+"-attempt-1-turn" {
		t.Fatalf("turn idempotency key B = %q", firstB.IdempotencyKey)
	}
	if !rt.CompleteTurn(firstB.SessionID, firstB.Turn.ID, "failed", "error", "provider_overloaded", "upstream busy", "") {
		t.Fatal("complete first turn B failed")
	}
	var secondB testutil.SubmittedTurn
	testutil.Eventually(t, 4*time.Second, func() bool {
		got := rt.SubmittedTurns()
		if len(got) >= 3 {
			secondB = got[2]
			return true
		}
		return false
	})
	if secondB.IdempotencyKey != "fleet-"+taskB+"-attempt-2-turn" {
		t.Fatalf("retry turn idempotency key B = %q", secondB.IdempotencyKey)
	}
	for _, want := range []string{"file:///tmp/w36/retry-spec.md", "https://example.com/w36/retry-context"} {
		if !strings.Contains(secondB.Input, want) {
			t.Fatalf("retry turn input B missing %q: %q", want, secondB.Input)
		}
	}
	answer := "done\n```json\n{\"ok\":true,\"artifacts\":[" +
		"{\"kind\":\"file\",\"uri\":\"file:///tmp/w36/result-a\",\"sha256\":\"abcd\",\"size\":4}," +
		"{\"kind\":\"url\",\"uri\":\"https://example.com/w36/result-b\"}," +
		"{\"kind\":\"evil\",\"uri\":\"ftp://example.com/w36/skip\"}]}\n```"
	if !rt.CompleteTurn(secondB.SessionID, secondB.Turn.ID, "completed", "stop", "", "", answer) {
		t.Fatal("complete second turn B failed")
	}
	taskBRow := env.waitTask(taskB, 4*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if taskBRow.Result == nil || taskBRow.Result.Attempt != 2 || taskBRow.Result.Status != domain.ResultSucceeded {
		t.Fatalf("task B result = %+v", taskBRow.Result)
	}
	if !json.Valid(taskBRow.Result.Output) || !strings.Contains(string(taskBRow.Result.Output), "file:///tmp/w36/result-a") {
		t.Fatalf("task B result output = %s", taskBRow.Result.Output)
	}
	detailB := env.getTask(taskB)
	if len(detailB.Task.Inputs) != 2 || detailB.Attempts == nil || len(detailB.Attempts) != 2 ||
		detailB.Attempts[0].State != domain.AttemptFailed ||
		detailB.Attempts[0].Error == nil || detailB.Attempts[0].Error.Code != "provider_overloaded" ||
		detailB.Attempts[1].State != domain.AttemptSucceeded {
		t.Fatalf("task B detail = %+v", detailB)
	}
	winningAttemptID := detailB.Attempts[1].ID

	type artifactPage struct {
		TaskID    string `json:"task_id"`
		Artifacts []struct {
			ID        string            `json:"id"`
			TaskID    string            `json:"task_id"`
			AttemptID string            `json:"attempt_id"`
			Kind      string            `json:"kind"`
			URI       string            `json:"uri"`
			Verified  bool              `json:"verified"`
			Metadata  map[string]string `json:"metadata"`
		} `json:"artifacts"`
		NextAfter *string `json:"next_after"`
	}
	fetchArtifacts := func(query string) artifactPage {
		t.Helper()
		status, raw := env.do(http.MethodGet, "/v1/tasks/"+taskB+"/artifacts"+query, "", nil)
		if status != http.StatusOK {
			t.Fatalf("artifacts B%s status=%d body=%s", query, status, raw)
		}
		var out artifactPage
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode artifacts B%s: %v", query, err)
		}
		if out.NextAfter == nil {
			t.Fatalf("artifacts B%s missing next_after: %s", query, raw)
		}
		return out
	}
	all := fetchArtifacts("")
	if all.TaskID != taskB || len(all.Artifacts) != 2 || *all.NextAfter != "" {
		t.Fatalf("artifact page B all = %+v", all)
	}
	for _, a := range all.Artifacts {
		if a.TaskID != taskB || a.AttemptID != winningAttemptID || a.Verified ||
			a.Metadata["unverified"] != "true" || a.URI == "ftp://example.com/w36/skip" {
			t.Fatalf("artifact view B = %+v", a)
		}
	}
	page1 := fetchArtifacts("?limit=1")
	page2 := fetchArtifacts("?limit=1&after=" + url.QueryEscape(*page1.NextAfter))
	if len(page1.Artifacts) != 1 || len(page2.Artifacts) != 1 || *page2.NextAfter != "" ||
		page1.Artifacts[0].ID == page2.Artifacts[0].ID {
		t.Fatalf("artifact paging B page1=%+v page2=%+v", page1, page2)
	}
	// An artifact id from another task is not a valid cursor for task B.
	status, raw = env.do(http.MethodGet, "/v1/tasks/"+taskA+"/artifacts?after="+url.QueryEscape(page1.Artifacts[0].ID), "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, raw).Error.Code != "invalid_cursor" {
		t.Fatalf("cross-task artifact cursor status=%d body=%s", status, raw)
	}
	status, raw = env.do(http.MethodGet, "/v1/tasks/"+taskB+"/artifacts?limit=0", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, raw).Error.Code != "invalid_request" {
		t.Fatalf("artifact limit=0 status=%d body=%s", status, raw)
	}

	// Tasks pagination with filters and cursor errors.
	for i := 0; i < 4; i++ {
		env.createTaskOK(fmt.Sprintf(
			`{"goal":"w36 page task %d","capabilities":{"required":{"nonexistent":"yes"}}}`,
			i), map[string]string{"X-Fleet-Issuer": "w36-page"})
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
		q := "?issuer=w36-page&state=queued&limit=2"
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
			if item.Issuer != "w36-page" || item.State != "queued" {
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

	// Terminal SSE replay for task A: persisted chain reaches task.cancelled.
	status, streamA := env.do(http.MethodGet, "/v1/tasks/"+taskA+"/events", "", nil)
	if status != http.StatusOK {
		t.Fatalf("events A status=%d body=%s", status, streamA)
	}
	lastPos := -1
	for _, ev := range []string{"event: task.created", "event: task.running", "event: task.cancelled"} {
		pos := strings.Index(string(streamA), ev)
		if pos <= lastPos {
			t.Fatalf("SSE A missing/out of order at %q:\n%s", ev, streamA)
		}
		lastPos = pos
	}

	// Audit chain is healthy after the full chain; the verify endpoint and
	// Prometheus metrics expose the same state.
	status, raw = env.do(http.MethodGet, "/v1/audit/verify", "", nil)
	if status != http.StatusOK {
		t.Fatalf("audit verify status=%d body=%s", status, raw)
	}
	var verify struct {
		OK        bool   `json:"ok"`
		Events    int64  `json:"events"`
		HeadHash  string `json:"head_hash"`
		BrokenSeq int64  `json:"broken_seq"`
		Reason    string `json:"reason"`
	}
	if err := json.Unmarshal(raw, &verify); err != nil || !verify.OK || verify.Events == 0 || verify.HeadHash == "" {
		t.Fatalf("audit verify = %s err=%v", raw, err)
	}
	if metricsText := w36Metrics(t, env); !strings.Contains(metricsText, "fleet_audit_chain_ok 1") {
		t.Fatalf("metrics missing healthy audit gauge:\n%s", metricsText)
	}

	type auditPage struct {
		Events []struct {
			Seq    int64  `json:"seq"`
			Action string `json:"action"`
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
		if page.NextAfter <= auditAfter || page.NextAfter >= verify.Events || len(page.Events) == 0 {
			break
		}
		auditAfter = page.NextAfter
		if auditPages > 100 {
			t.Fatalf("audit pagination did not terminate at seq %d/%d", auditAfter, verify.Events)
		}
	}
	for _, want := range []string{"node.registered", "task.create", "task.cancel"} {
		if !actions[want] {
			t.Fatalf("audit pages missing %q: %v", want, actions)
		}
	}
	status, raw = env.do(http.MethodGet, "/v1/audit/events?after=abc", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, raw).Error.Code != "invalid_request" {
		t.Fatalf("audit bad after status=%d body=%s", status, raw)
	}
	status, raw = env.do(http.MethodGet, "/v1/audit/events?limit=0", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, raw).Error.Code != "invalid_request" {
		t.Fatalf("audit bad limit status=%d body=%s", status, raw)
	}

	// Out-of-band tamper (drop trigger + rewrite seq 2): the live verify
	// endpoint must report ok=false at the first broken seq without leaking the
	// tampered detail, and the Prometheus gauge must flip to 0.
	tamperDB, err := sql.Open("sqlite", "file:"+env.dbPath+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	for _, stmt := range []string{
		`DROP TRIGGER audit_no_update`,
		`UPDATE audit_events SET detail_json='{"tampered":"w36-secret"}' WHERE seq=2`,
	} {
		if _, err := tamperDB.ExecContext(context.Background(), stmt); err != nil {
			_ = tamperDB.Close()
			t.Fatalf("tamper %q: %v", stmt, err)
		}
	}
	if err := tamperDB.Close(); err != nil {
		t.Fatalf("close raw sqlite: %v", err)
	}
	status, raw = env.do(http.MethodGet, "/v1/audit/verify", "", nil)
	if status != http.StatusOK {
		t.Fatalf("tampered audit verify status=%d body=%s", status, raw)
	}
	if err := json.Unmarshal(raw, &verify); err != nil {
		t.Fatalf("decode tampered audit verify: %v body=%s", err, raw)
	}
	if verify.OK || verify.BrokenSeq != 2 || verify.Reason != "hash mismatch" {
		t.Fatalf("tampered audit verify = %+v body=%s", verify, raw)
	}
	if bytes.Contains(raw, []byte("w36-secret")) || bytes.Contains(raw, []byte("tampered")) {
		t.Fatalf("audit verify leaked tampered detail: %s", raw)
	}
	metricsText := w36Metrics(t, env)
	if !strings.Contains(metricsText, "fleet_audit_chain_ok 0") ||
		strings.Contains(metricsText, "fleet_audit_chain_ok 1") {
		t.Fatalf("metrics did not flip audit gauge to 0:\n%s", metricsText)
	}
	// The rest of the control plane stays available and readable after the
	// broken chain is detected by the verify endpoint.
	status, raw = env.do(http.MethodGet, "/v1/healthz", "", nil)
	if status != http.StatusOK {
		t.Fatalf("healthz after tamper status=%d body=%s", status, raw)
	}
	taskAfterTamper := env.createTaskOK(`{"goal":"created after audit tamper","capabilities":{"required":{"nonexistent":"yes"}}}`, nil)
	if taskAfterTamper == "" {
		t.Fatal("create after tamper returned empty id")
	}
	status, raw = env.do(http.MethodGet, "/v1/audit/verify", "", nil)
	if status != http.StatusOK {
		t.Fatalf("audit verify after append status=%d body=%s", status, raw)
	}
	if err := json.Unmarshal(raw, &verify); err != nil || verify.OK || verify.BrokenSeq != 2 {
		t.Fatalf("audit verify after append = %+v body=%s err=%v", verify, raw, err)
	}
}
