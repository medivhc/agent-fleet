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

func w39AddUsage(a, b domain.Usage) domain.Usage {
	return domain.Usage{
		PromptTokens:     a.PromptTokens + b.PromptTokens,
		CompletionTokens: a.CompletionTokens + b.CompletionTokens,
		TotalTokens:      a.TotalTokens + b.TotalTokens,
		CostUSD:          a.CostUSD + b.CostUSD,
	}
}

type w39Task struct {
	ID                string               `json:"id"`
	State             domain.TaskState     `json:"state"`
	Attempts          int                  `json:"attempts"`
	Version           int64                `json:"version"`
	AssignedNode      *string              `json:"assigned_node"`
	MinRuntimeVersion string               `json:"min_runtime_version"`
	Result            *domain.TaskResult   `json:"result"`
	UsageTotal        domain.Usage         `json:"usage_total"`
	UsageWinning      domain.Usage         `json:"usage_winning"`
	Inputs            []domain.ArtifactRef `json:"inputs"`
}

type w39Detail struct {
	Task     w39Task `json:"task"`
	Attempts []struct {
		ID     string              `json:"id"`
		Number int                 `json:"attempt_no"`
		NodeID string              `json:"node_id"`
		State  domain.AttemptState `json:"state"`
		Usage  domain.Usage        `json:"usage"`
		Error  *domain.TaskError   `json:"error"`
		Result *domain.TaskResult  `json:"result"`
	} `json:"attempts"`
}

type w39UsageResponse struct {
	Task   w39Task            `json:"task"`
	Result *domain.TaskResult `json:"result"`
}

func w39AssertUsageKeys(t *testing.T, task map[string]any, where string) {
	t.Helper()
	for _, key := range []string{"usage_total", "usage_winning"} {
		raw, ok := task[key]
		if !ok {
			t.Fatalf("%s missing %s: %+v", where, key, task)
		}
		obj, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("%s %s is not an object: %T", where, key, raw)
		}
		for _, field := range []string{"prompt_tokens", "completion_tokens", "total_tokens", "cost_usd"} {
			if _, ok := obj[field]; !ok {
				t.Fatalf("%s %s missing %s: %+v", where, key, field, obj)
			}
		}
	}
}

func w39AssertEnvelopeUsageKeys(t *testing.T, raw []byte, where string) {
	t.Helper()
	var env map[string]any
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("%s decode envelope: %v body=%s", where, err, raw)
	}
	task, ok := env["task"].(map[string]any)
	if !ok {
		t.Fatalf("%s missing task object: %s", where, raw)
	}
	w39AssertUsageKeys(t, task, where)
}

// TestE2EAcceptanceW39FullChainMinRuntimeVersion walks the latest main full
// control-plane chain with the W-38 min_runtime_version capability:
//
//	/v1/version schema 9 + invalid floor rejection
//	→ POST /v1/tasks (inputs + Idempotency-Key + min_runtime_version)
//	→ routing hard-filter skips low-version node
//	→ failed attempt callback with usage → retry on qualified node
//	→ handoff to low-version node rejected with 409 version_mismatch
//	→ runtime success usage → result/usage read surfaces, artifacts, SSE
//	→ unsatisfiable floor stays queued with no attempts
//	→ audit chain healthy, metrics gauge 1, tamper visible as gauge 0
func TestE2EAcceptanceW39FullChainMinRuntimeVersion(t *testing.T) {
	rtOld := testutil.NewFakeRuntime(t)
	rtNew := testutil.NewFakeRuntime(t)
	rtOld.Version.Version = "0.8.0"
	rtNew.Version.Version = "agent-runtime/v0.9.1-rc.1"
	metrics := obs.NewPrometheusMetrics()
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{
		"node-old": rtOld,
		"node-new": rtNew,
	}, func(o *envOptions) {
		o.metrics = metrics
		o.retryBase = 2 * time.Millisecond
	})
	ctx := context.Background()
	for nid, version := range map[domain.NodeID]string{
		"node-old": "0.8.0",
		"node-new": "agent-runtime/v0.9.1-rc.1",
	} {
		if err := env.reg.Heartbeat(ctx, domain.Heartbeat{
			NodeID: nid, Status: domain.NodeHealthy, Version: version, At: time.Now().UTC(),
		}); err != nil {
			t.Fatalf("heartbeat %s: %v", nid, err)
		}
	}

	// Schema version 9 includes 0009_task_min_runtime_version.sql.
	status, raw := env.do(http.MethodGet, "/v1/version", "", nil)
	if status != http.StatusOK {
		t.Fatalf("version status=%d body=%s", status, raw)
	}
	var ver struct {
		Version       string `json:"version"`
		SchemaVersion int    `json:"schema_version"`
	}
	if err := json.Unmarshal(raw, &ver); err != nil {
		t.Fatalf("decode version: %v body=%s", err, raw)
	}
	if ver.Version != "e2e" || ver.SchemaVersion != 9 {
		t.Fatalf("version = %+v, want e2e schema 9", ver)
	}

	// Invalid min_runtime_version is rejected as invalid_request.
	for _, bad := range []string{"dev", "fake", "1.2.3.4", "1.2-rc1", "-1", "1.x"} {
		body := fmt.Sprintf(`{"goal":"bad floor","min_runtime_version":%q}`, bad)
		status, raw = env.do(http.MethodPost, "/v1/tasks", body, nil)
		if status != http.StatusBadRequest || decodeWireError(t, raw).Error.Code != "invalid_request" {
			t.Fatalf("invalid min_runtime_version %q status=%d body=%s", bad, status, raw)
		}
	}
	if len(rtOld.SubmittedTurns()) != 0 || len(rtNew.SubmittedTurns()) != 0 {
		t.Fatalf("invalid tasks dispatched to runtime")
	}

	u1 := domain.Usage{PromptTokens: 3, CompletionTokens: 4, TotalTokens: 7, CostUSD: 0.125}
	u2 := domain.Usage{PromptTokens: 8, CompletionTokens: 5, TotalTokens: 13, CostUSD: 0.375}

	// ---- Task 1: constrained full chain ----
	body1 := `{
		"goal": "acceptance w39 min runtime full chain",
		"acceptance": "qualified node runs, low version rejected on handoff",
		"inputs": [
			{"uri": "file:///tmp/w39/spec.md", "metadata": {"role": "spec"}},
			{"kind": "url", "uri": "https://example.com/w39/context", "sha256": "cafe", "size": 5}
		],
		"capabilities": {"required": {"os": "linux"}},
		"min_runtime_version": " v0.9 ",
		"max_attempts": 2,
		"timeout": "10s",
		"result_format": "json",
		"metadata": {"model": "gpt-test", "workspace": "/workspace/e2e", "issuer": "spoofed"}
	}`
	headers := map[string]string{"Idempotency-Key": "w39-version-1", "X-Fleet-Issuer": "w39-ci"}
	status, created := env.postTask(body1, headers)
	if status != http.StatusCreated || created.ID == "" || created.State != "queued" || created.Issuer != "w39-ci" {
		t.Fatalf("create task1 status=%d task=%+v", status, created)
	}
	task1 := created.ID
	if replayStatus, replay := env.postTask(body1, headers); replayStatus != http.StatusOK || replay.ID != task1 {
		t.Fatalf("idempotent replay status=%d task=%+v", replayStatus, replay)
	}
	status, raw = env.do(http.MethodPost, "/v1/tasks", `{"goal":"different w39"}`, headers)
	if status != http.StatusConflict || decodeWireError(t, raw).Error.Code != "idempotency_conflict" {
		t.Fatalf("idempotency conflict status=%d body=%s", status, raw)
	}

	first := env.waitSubmitted(rtNew, 1, 3*time.Second)[0]
	if got := len(rtOld.SubmittedTurns()); got != 0 {
		t.Fatalf("node-old received %d turns, want 0", got)
	}
	if first.IdempotencyKey != "fleet-"+task1+"-attempt-1-turn" {
		t.Fatalf("turn1 idempotency key = %q", first.IdempotencyKey)
	}
	for _, want := range []string{"输入：", "file:///tmp/w39/spec.md", "https://example.com/w39/context"} {
		if !strings.Contains(first.Input, want) {
			t.Fatalf("turn1 input missing %q: %q", want, first.Input)
		}
	}
	env.waitTask(task1, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	status, raw = env.do(http.MethodGet, "/v1/tasks/"+task1, "", nil)
	if status != http.StatusOK {
		t.Fatalf("running detail status=%d body=%s", status, raw)
	}
	w39AssertEnvelopeUsageKeys(t, raw, "task1 running detail")
	var running w39Detail
	if err := json.Unmarshal(raw, &running); err != nil {
		t.Fatalf("decode running detail: %v body=%s", err, raw)
	}
	if running.Task.MinRuntimeVersion != "0.9.0" ||
		running.Task.UsageTotal != (domain.Usage{}) || running.Task.UsageWinning != (domain.Usage{}) ||
		len(running.Task.Inputs) != 2 ||
		running.Task.Inputs[0].Kind != "file" ||
		running.Task.Inputs[0].Metadata["role"] != "spec" ||
		running.Task.Inputs[1].Kind != "url" ||
		running.Task.Inputs[1].SHA256 != "cafe" || running.Task.Inputs[1].Size != 5 {
		t.Fatalf("running task view = %+v inputs=%+v", running.Task, running.Task.Inputs)
	}
	if len(running.Attempts) != 1 || running.Attempts[0].State != domain.AttemptRunning ||
		running.Attempts[0].NodeID != "node-new" {
		t.Fatalf("running attempts = %+v", running.Attempts)
	}
	attempt1 := running.Attempts[0].ID

	// Handoff to the low-version node must be rejected before any migration.
	status, raw = env.do(http.MethodPost, "/v1/tasks/"+task1+"/handoff",
		`{"to_node":"node-old"}`, nil)
	if status != http.StatusConflict || decodeWireError(t, raw).Error.Code != "version_mismatch" {
		t.Fatalf("handoff to node-old status=%d body=%s", status, raw)
	}
	if got := len(rtOld.SubmittedTurns()); got != 0 {
		t.Fatalf("handoff mismatch still submitted %d turns to node-old", got)
	}
	if attempts := env.attempts(task1); len(attempts) != 1 || attempts[0].State != domain.AttemptRunning {
		t.Fatalf("handoff mismatch changed attempts: %+v", attempts)
	}

	failReport := fmt.Sprintf(`{
		"status": "failed",
		"error": {"code": "provider_overloaded", "message": "upstream busy", "retryable": true},
		"usage": {"prompt_tokens": %d, "completion_tokens": %d, "total_tokens": %d, "cost_usd": %v},
		"session_id": %q,
		"turn_id": %q
	}`, u1.PromptTokens, u1.CompletionTokens, u1.TotalTokens, u1.CostUSD, first.SessionID, first.Turn.ID)
	status, raw = env.do(http.MethodPost,
		"/v1/tasks/"+task1+"/attempts/"+attempt1+"/result", failReport, nil)
	if status != http.StatusOK {
		t.Fatalf("attempt1 callback status=%d body=%s", status, raw)
	}
	w39AssertEnvelopeUsageKeys(t, raw, "attempt1 callback")
	var retryResp w39UsageResponse
	if err := json.Unmarshal(raw, &retryResp); err != nil {
		t.Fatalf("decode attempt1 callback: %v body=%s", err, raw)
	}
	if retryResp.Task.State != domain.TaskRetryWait || retryResp.Task.Result != nil ||
		retryResp.Task.UsageTotal != u1 || retryResp.Task.UsageWinning != u1 ||
		retryResp.Task.MinRuntimeVersion != "0.9.0" {
		t.Fatalf("retry_wait snapshot = %+v result=%+v", retryResp.Task, retryResp.Result)
	}

	var second testutil.SubmittedTurn
	testutil.Eventually(t, 4*time.Second, func() bool {
		got := rtNew.SubmittedTurns()
		if len(got) >= 2 {
			second = got[1]
			return true
		}
		return false
	})
	if second.IdempotencyKey != "fleet-"+task1+"-attempt-2-turn" {
		t.Fatalf("turn2 idempotency key = %q", second.IdempotencyKey)
	}
	for _, want := range []string{"file:///tmp/w39/spec.md", "https://example.com/w39/context"} {
		if !strings.Contains(second.Input, want) {
			t.Fatalf("turn2 input missing %q: %q", want, second.Input)
		}
	}
	if got := len(rtOld.SubmittedTurns()); got != 0 {
		t.Fatalf("retry dispatched %d turns to node-old", got)
	}
	rtNew.SetSessionUsage(second.SessionID, u2)
	answer := "done\n```json\n{\"ok\":true,\"artifacts\":[" +
		"{\"kind\":\"file\",\"uri\":\"file:///tmp/w39/result-a\",\"sha256\":\"abcd\",\"size\":4}," +
		"{\"kind\":\"url\",\"uri\":\"https://example.com/w39/result-b\"}," +
		"{\"kind\":\"evil\",\"uri\":\"ftp://example.com/w39/skip\"}]}\n```"
	if !rtNew.CompleteTurn(second.SessionID, second.Turn.ID, "completed", "stop", "", "", answer) {
		t.Fatal("complete task1 attempt2 turn failed")
	}
	row := env.waitTask(task1, 4*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if row.Result == nil || row.Result.Attempt != 2 || row.Result.Status != domain.ResultSucceeded {
		t.Fatalf("task1 result = %+v", row.Result)
	}

	wantTotal := w39AddUsage(u1, u2)
	status, raw = env.do(http.MethodGet, "/v1/tasks/"+task1, "", nil)
	if status != http.StatusOK {
		t.Fatalf("succeeded detail status=%d body=%s", status, raw)
	}
	w39AssertEnvelopeUsageKeys(t, raw, "task1 succeeded detail")
	var detail w39Detail
	if err := json.Unmarshal(raw, &detail); err != nil {
		t.Fatalf("decode task1 detail: %v body=%s", err, raw)
	}
	if detail.Task.State != domain.TaskSucceeded || detail.Task.MinRuntimeVersion != "0.9.0" ||
		detail.Task.Result == nil || detail.Task.Result.Usage != u2 ||
		detail.Task.UsageTotal != wantTotal || detail.Task.UsageWinning != u2 ||
		detail.Task.AssignedNode == nil || *detail.Task.AssignedNode != "node-new" {
		t.Fatalf("task1 detail = %+v result=%+v", detail.Task, detail.Task.Result)
	}
	if len(detail.Attempts) != 2 ||
		detail.Attempts[0].State != domain.AttemptFailed ||
		detail.Attempts[0].NodeID != "node-new" || detail.Attempts[0].Usage != u1 ||
		detail.Attempts[0].Error == nil || detail.Attempts[0].Error.Code != "provider_overloaded" ||
		detail.Attempts[1].State != domain.AttemptSucceeded ||
		detail.Attempts[1].NodeID != "node-new" || detail.Attempts[1].Usage != u2 {
		t.Fatalf("task1 attempts = %+v", detail.Attempts)
	}
	winningAttemptID := detail.Attempts[1].ID

	// Task list exposes canonical min_runtime_version and usage fields.
	status, raw = env.do(http.MethodGet, "/v1/tasks?issuer=w39-ci&limit=10", "", nil)
	if status != http.StatusOK {
		t.Fatalf("list w39-ci status=%d body=%s", status, raw)
	}
	var list struct {
		Tasks []json.RawMessage `json:"tasks"`
	}
	if err := json.Unmarshal(raw, &list); err != nil || len(list.Tasks) != 1 {
		t.Fatalf("list w39-ci len=%d err=%v body=%s", len(list.Tasks), err, raw)
	}
	var rawItem map[string]any
	if err := json.Unmarshal(list.Tasks[0], &rawItem); err != nil {
		t.Fatalf("decode raw list item: %v", err)
	}
	w39AssertUsageKeys(t, rawItem, "task list item")
	var item w39Task
	if err := json.Unmarshal(list.Tasks[0], &item); err != nil {
		t.Fatalf("decode list item: %v", err)
	}
	if item.ID != task1 || item.MinRuntimeVersion != "0.9.0" ||
		item.UsageTotal != wantTotal || item.UsageWinning != u2 {
		t.Fatalf("list item = %+v", item)
	}

	// Artifacts: winning attempt only, sanitized, cursor paging works.
	type artifactPage struct {
		TaskID    string `json:"task_id"`
		Artifacts []struct {
			ID       string            `json:"id"`
			TaskID   string            `json:"task_id"`
			Attempt  string            `json:"attempt_id"`
			URI      string            `json:"uri"`
			Verified bool              `json:"verified"`
			Metadata map[string]string `json:"metadata"`
		} `json:"artifacts"`
		NextAfter *string `json:"next_after"`
	}
	fetchArtifacts := func(query string) artifactPage {
		t.Helper()
		status, raw := env.do(http.MethodGet, "/v1/tasks/"+task1+"/artifacts"+query, "", nil)
		if status != http.StatusOK {
			t.Fatalf("artifacts%s status=%d body=%s", query, status, raw)
		}
		var out artifactPage
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode artifacts%s: %v body=%s", query, err, raw)
		}
		if out.NextAfter == nil {
			t.Fatalf("artifacts%s missing next_after: %s", query, raw)
		}
		return out
	}
	allArtifacts := fetchArtifacts("")
	if allArtifacts.TaskID != task1 || len(allArtifacts.Artifacts) != 2 || *allArtifacts.NextAfter != "" {
		t.Fatalf("artifacts all = %+v", allArtifacts)
	}
	for _, a := range allArtifacts.Artifacts {
		if a.TaskID != task1 || a.Attempt != winningAttemptID || a.Verified ||
			a.Metadata["unverified"] != "true" || a.URI == "ftp://example.com/w39/skip" {
			t.Fatalf("artifact view = %+v", a)
		}
	}
	page1 := fetchArtifacts("?limit=1")
	page2 := fetchArtifacts("?limit=1&after=" + url.QueryEscape(*page1.NextAfter))
	if len(page1.Artifacts) != 1 || len(page2.Artifacts) != 1 ||
		*page2.NextAfter != "" || page1.Artifacts[0].ID == page2.Artifacts[0].ID {
		t.Fatalf("artifact paging page1=%+v page2=%+v", page1, page2)
	}

	// Terminal SSE replay in order.
	status, stream := env.do(http.MethodGet, "/v1/tasks/"+task1+"/events", "", nil)
	if status != http.StatusOK {
		t.Fatalf("events status=%d body=%s", status, stream)
	}
	lastPos := -1
	for _, ev := range []string{"event: task.created", "event: task.running", "event: task.succeeded"} {
		pos := strings.Index(string(stream), ev)
		if pos <= lastPos {
			t.Fatalf("SSE missing/out of order at %q:\n%s", ev, stream)
		}
		lastPos = pos
	}

	// ---- Task 2: unsatisfiable floor stays queued with no attempts ----
	status, created2 := env.postTask(`{
		"goal": "w39 no runtime is new enough",
		"capabilities": {"required": {"os": "linux"}},
		"min_runtime_version": "2.0.0",
		"max_attempts": 1,
		"timeout": "5s"
	}`, map[string]string{"X-Fleet-Issuer": "w39-queued"})
	if status != http.StatusCreated || created2.ID == "" {
		t.Fatalf("create task2 status=%d task=%+v", status, created2)
	}
	task2 := created2.ID
	unsat := env.waitTask(task2, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskQueued && task.StateReason == "no_capacity"
	})
	if unsat.Attempts != 0 || unsat.MinRuntimeVersion != "2.0.0" {
		t.Fatalf("unsatisfiable task = %+v", unsat)
	}
	if attempts := env.attempts(task2); len(attempts) != 0 {
		t.Fatalf("unsatisfiable task attempts = %+v", attempts)
	}
	if len(rtOld.SubmittedTurns()) != 0 || len(rtNew.SubmittedTurns()) != 2 {
		t.Fatalf("runtime submissions changed: old=%d new=%d",
			len(rtOld.SubmittedTurns()), len(rtNew.SubmittedTurns()))
	}
	status, raw = env.do(http.MethodGet, "/v1/tasks/"+task2, "", nil)
	if status != http.StatusOK {
		t.Fatalf("detail task2 status=%d body=%s", status, raw)
	}
	w39AssertEnvelopeUsageKeys(t, raw, "task2 queued detail")
	var detail2 w39Detail
	if err := json.Unmarshal(raw, &detail2); err != nil {
		t.Fatalf("decode task2: %v body=%s", err, raw)
	}
	if detail2.Task.State != domain.TaskQueued || detail2.Task.MinRuntimeVersion != "2.0.0" ||
		detail2.Task.UsageTotal != (domain.Usage{}) || detail2.Task.UsageWinning != (domain.Usage{}) {
		t.Fatalf("queued task view = %+v", detail2.Task)
	}
	status, raw = env.do(http.MethodGet, "/v1/tasks?issuer=w39-queued&state=queued", "", nil)
	if status != http.StatusOK {
		t.Fatalf("queued list status=%d body=%s", status, raw)
	}
	if err := json.Unmarshal(raw, &list); err != nil || len(list.Tasks) != 1 {
		t.Fatalf("queued list len=%d err=%v body=%s", len(list.Tasks), err, raw)
	}
	var queuedItem map[string]any
	if err := json.Unmarshal(list.Tasks[0], &queuedItem); err != nil {
		t.Fatalf("decode queued list item: %v", err)
	}
	w39AssertUsageKeys(t, queuedItem, "queued list item")

	// ---- Audit chain healthy, metrics gauge, and tamper visibility ----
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
	status, raw = env.do(http.MethodGet, "/v1/metrics", "", nil)
	if status != http.StatusOK || !strings.Contains(string(raw), "fleet_audit_chain_ok 1") {
		t.Fatalf("metrics missing healthy audit gauge status=%d body=%s", status, raw)
	}

	tamperDB, err := sql.Open("sqlite", "file:"+env.dbPath+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	for _, stmt := range []string{
		`DROP TRIGGER audit_no_update`,
		`UPDATE audit_events SET detail_json='{"tampered":"w39-secret"}' WHERE seq=2`,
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
		t.Fatalf("decode tampered verify: %v body=%s", err, raw)
	}
	if verify.OK || verify.BrokenSeq != 2 || verify.Reason != "hash mismatch" {
		t.Fatalf("tampered verify = %+v body=%s", verify, raw)
	}
	if bytes.Contains(raw, []byte("w39-secret")) || bytes.Contains(raw, []byte("tampered")) {
		t.Fatalf("tampered verify leaked detail: %s", raw)
	}
	status, raw = env.do(http.MethodGet, "/v1/metrics", "", nil)
	if status != http.StatusOK ||
		!strings.Contains(string(raw), "fleet_audit_chain_ok 0") ||
		strings.Contains(string(raw), "fleet_audit_chain_ok 1") {
		t.Fatalf("metrics did not flip audit gauge to 0 status=%d body=%s", status, raw)
	}
}
