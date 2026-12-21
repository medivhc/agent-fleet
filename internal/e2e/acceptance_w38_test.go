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

func w38Add(a, b domain.Usage) domain.Usage {
	return domain.Usage{
		PromptTokens:     a.PromptTokens + b.PromptTokens,
		CompletionTokens: a.CompletionTokens + b.CompletionTokens,
		TotalTokens:      a.TotalTokens + b.TotalTokens,
		CostUSD:          a.CostUSD + b.CostUSD,
	}
}

type w38Task struct {
	ID           string               `json:"id"`
	State        domain.TaskState     `json:"state"`
	Attempts     int                  `json:"attempts"`
	Version      int64                `json:"version"`
	Result       *domain.TaskResult   `json:"result"`
	UsageTotal   domain.Usage         `json:"usage_total"`
	UsageWinning domain.Usage         `json:"usage_winning"`
	Inputs       []domain.ArtifactRef `json:"inputs"`
}

type w38Detail struct {
	Task     w38Task `json:"task"`
	Attempts []struct {
		ID     string              `json:"id"`
		Number int                 `json:"attempt_no"`
		State  domain.AttemptState `json:"state"`
		Usage  domain.Usage        `json:"usage"`
		Error  *domain.TaskError   `json:"error"`
		Result *domain.TaskResult  `json:"result"`
	} `json:"attempts"`
}

type w38UsageResponse struct {
	Task   w38Task            `json:"task"`
	Result *domain.TaskResult `json:"result"`
}

// w38AssertUsageKeys checks that a task JSON object always carries both usage
// objects and each object carries all four numeric usage keys.
func w38AssertUsageKeys(t *testing.T, task map[string]any, where string) {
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

func w38AssertDetailUsageKeys(t *testing.T, raw []byte, where string) {
	t.Helper()
	var env map[string]any
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("%s decode envelope: %v body=%s", where, err, raw)
	}
	task, ok := env["task"].(map[string]any)
	if !ok {
		t.Fatalf("%s missing task object: %s", where, raw)
	}
	w38AssertUsageKeys(t, task, where)
}

func w38AssertResponseUsageKeys(t *testing.T, raw []byte, where string) {
	t.Helper()
	var env map[string]any
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("%s decode envelope: %v body=%s", where, err, raw)
	}
	task, ok := env["task"].(map[string]any)
	if !ok {
		t.Fatalf("%s missing task object: %s", where, raw)
	}
	w38AssertUsageKeys(t, task, where)
}

// TestE2EAcceptanceW38FullChainAndUsageReadSurface walks the full control
// plane chain on the latest origin/main, including the W-36 task usage read
// surface:
//
//	POST /v1/tasks (inputs + Idempotency-Key)
//	→ dispatch/retry with per-attempt usage → result callback / runtime turn
//	→ GET /v1/tasks/{id}, GET /v1/tasks expose usage_total/usage_winning
//	→ succeeded (retry), failed (exhausted), cancelled and queued zero views
//	→ artifacts/tasks pagination, terminal SSE replay, audit chain health
//	→ out-of-band audit tamper remains visible via verify + metrics
func TestE2EAcceptanceW38FullChainAndUsageReadSurface(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	metrics := obs.NewPrometheusMetrics()
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.metrics = metrics
		o.retryBase = 2 * time.Millisecond
	})

	u1 := domain.Usage{PromptTokens: 2, CompletionTokens: 3, TotalTokens: 5, CostUSD: 0.125}
	u2 := domain.Usage{PromptTokens: 7, CompletionTokens: 3, TotalTokens: 10, CostUSD: 0.25}
	u3 := domain.Usage{PromptTokens: 1, CompletionTokens: 1, TotalTokens: 2, CostUSD: 0.0625}
	u4 := domain.Usage{PromptTokens: 4, CompletionTokens: 6, TotalTokens: 10, CostUSD: 0.1875}

	// ---- Task 1: inputs/idempotency → failed attempt 1 → runtime success 2 ----
	body1 := `{
		"goal": "acceptance w38 usage read surface",
		"acceptance": "retry attempt wins and usage split is visible",
		"inputs": [
			{"uri": "file:///tmp/w38/spec.md", "metadata": {"role": "spec"}},
			{"kind": "url", "uri": "https://example.com/w38/context", "sha256": "beef", "size": 7}
		],
		"capabilities": {"required": {"os": "linux"}},
		"max_attempts": 2,
		"timeout": "10s",
		"result_format": "json",
		"metadata": {"model": "gpt-test", "workspace": "/workspace/e2e", "issuer": "spoofed"}
	}`
	headers1 := map[string]string{"Idempotency-Key": "w38-usage-1", "X-Fleet-Issuer": "w38-ci"}
	status, created1 := env.postTask(body1, headers1)
	if status != http.StatusCreated || created1.ID == "" || created1.State != "queued" || created1.Issuer != "w38-ci" {
		t.Fatalf("create task1 status=%d task=%+v", status, created1)
	}
	task1 := created1.ID
	if replayStatus, replay := env.postTask(body1, headers1); replayStatus != http.StatusOK || replay.ID != task1 {
		t.Fatalf("idempotent replay task1 status=%d task=%+v", replayStatus, replay)
	}
	status, raw := env.do(http.MethodPost, "/v1/tasks", `{"goal":"different w38"}`, headers1)
	if status != http.StatusConflict || decodeWireError(t, raw).Error.Code != "idempotency_conflict" {
		t.Fatalf("idempotency conflict task1 status=%d body=%s", status, raw)
	}

	first1 := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	if first1.IdempotencyKey != "fleet-"+task1+"-attempt-1-turn" {
		t.Fatalf("turn 1 idempotency key = %q", first1.IdempotencyKey)
	}
	for _, want := range []string{"输入：", "file:///tmp/w38/spec.md", "https://example.com/w38/context"} {
		if !strings.Contains(first1.Input, want) {
			t.Fatalf("turn 1 input missing %q: %q", want, first1.Input)
		}
	}
	env.waitTask(task1, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	status, raw = env.do(http.MethodGet, "/v1/tasks/"+task1, "", nil)
	if status != http.StatusOK {
		t.Fatalf("detail task1 running status=%d body=%s", status, raw)
	}
	w38AssertDetailUsageKeys(t, raw, "task1 running detail")
	var running1 w38Detail
	if err := json.Unmarshal(raw, &running1); err != nil {
		t.Fatalf("decode task1 running: %v body=%s", err, raw)
	}
	if len(running1.Task.Inputs) != 2 ||
		running1.Task.Inputs[0].Kind != "file" ||
		running1.Task.Inputs[0].URI != "file:///tmp/w38/spec.md" ||
		running1.Task.Inputs[0].Metadata["role"] != "spec" ||
		running1.Task.Inputs[1].Kind != "url" ||
		running1.Task.Inputs[1].URI != "https://example.com/w38/context" ||
		running1.Task.Inputs[1].SHA256 != "beef" || running1.Task.Inputs[1].Size != 7 {
		t.Fatalf("normalized inputs task1 = %+v", running1.Task.Inputs)
	}
	if running1.Task.UsageTotal != (domain.Usage{}) || running1.Task.UsageWinning != (domain.Usage{}) {
		t.Fatalf("running task1 usage should be zero: total=%+v winning=%+v",
			running1.Task.UsageTotal, running1.Task.UsageWinning)
	}
	if len(running1.Attempts) != 1 || running1.Attempts[0].State != domain.AttemptRunning {
		t.Fatalf("task1 running attempts = %+v", running1.Attempts)
	}
	attempt1 := running1.Attempts[0].ID

	failReport := fmt.Sprintf(`{
		"status": "failed",
		"error": {"code": "provider_overloaded", "message": "upstream busy", "retryable": true},
		"usage": {"prompt_tokens": %d, "completion_tokens": %d, "total_tokens": %d, "cost_usd": %v},
		"session_id": %q,
		"turn_id": %q
	}`, u1.PromptTokens, u1.CompletionTokens, u1.TotalTokens, u1.CostUSD, first1.SessionID, first1.Turn.ID)
	status, raw = env.do(http.MethodPost,
		"/v1/tasks/"+task1+"/attempts/"+attempt1+"/result", failReport, nil)
	if status != http.StatusOK {
		t.Fatalf("task1 attempt1 callback status=%d body=%s", status, raw)
	}
	w38AssertResponseUsageKeys(t, raw, "task1 attempt1 callback")
	var retryResp w38UsageResponse
	if err := json.Unmarshal(raw, &retryResp); err != nil {
		t.Fatalf("decode task1 attempt1 callback: %v body=%s", err, raw)
	}
	if retryResp.Task.State != domain.TaskRetryWait || retryResp.Task.Result != nil ||
		retryResp.Task.UsageTotal != u1 || retryResp.Task.UsageWinning != u1 {
		t.Fatalf("task1 retry_wait snapshot = %+v result=%+v", retryResp.Task, retryResp.Result)
	}

	var second1 testutil.SubmittedTurn
	testutil.Eventually(t, 4*time.Second, func() bool {
		got := rt.SubmittedTurns()
		if len(got) >= 2 {
			second1 = got[1]
			return true
		}
		return false
	})
	if second1.IdempotencyKey != "fleet-"+task1+"-attempt-2-turn" {
		t.Fatalf("turn 2 idempotency key = %q", second1.IdempotencyKey)
	}
	for _, want := range []string{"file:///tmp/w38/spec.md", "https://example.com/w38/context"} {
		if !strings.Contains(second1.Input, want) {
			t.Fatalf("retry turn input missing %q: %q", want, second1.Input)
		}
	}
	rt.SetSessionUsage(second1.SessionID, u2)
	answer := "done\n```json\n{\"ok\":true,\"artifacts\":[" +
		"{\"kind\":\"file\",\"uri\":\"file:///tmp/w38/result-a\",\"sha256\":\"abcd\",\"size\":4}," +
		"{\"kind\":\"url\",\"uri\":\"https://example.com/w38/result-b\"}," +
		"{\"kind\":\"evil\",\"uri\":\"ftp://example.com/w38/skip\"}]}\n```"
	if !rt.CompleteTurn(second1.SessionID, second1.Turn.ID, "completed", "stop", "", "", answer) {
		t.Fatal("complete task1 attempt2 turn failed")
	}
	task1Row := env.waitTask(task1, 4*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task1Row.Result == nil || task1Row.Result.Attempt != 2 || task1Row.Result.Status != domain.ResultSucceeded {
		t.Fatalf("task1 result = %+v", task1Row.Result)
	}

	wantTotalU1U2 := w38Add(u1, u2)
	status, raw = env.do(http.MethodGet, "/v1/tasks/"+task1, "", nil)
	if status != http.StatusOK {
		t.Fatalf("detail task1 succeeded status=%d body=%s", status, raw)
	}
	w38AssertDetailUsageKeys(t, raw, "task1 succeeded detail")
	var detail1 w38Detail
	if err := json.Unmarshal(raw, &detail1); err != nil {
		t.Fatalf("decode task1 detail: %v body=%s", err, raw)
	}
	if detail1.Task.Result == nil || detail1.Task.Result.Usage != u2 ||
		detail1.Task.UsageTotal != wantTotalU1U2 || detail1.Task.UsageWinning != u2 {
		t.Fatalf("task1 usage result=%+v total=%+v winning=%+v",
			detail1.Task.Result, detail1.Task.UsageTotal, detail1.Task.UsageWinning)
	}
	if len(detail1.Attempts) != 2 ||
		detail1.Attempts[0].State != domain.AttemptFailed ||
		detail1.Attempts[0].Usage != u1 ||
		detail1.Attempts[0].Error == nil || detail1.Attempts[0].Error.Code != "provider_overloaded" ||
		detail1.Attempts[1].State != domain.AttemptSucceeded ||
		detail1.Attempts[1].Usage != u2 {
		t.Fatalf("task1 attempts = %+v", detail1.Attempts)
	}
	winningAttemptID := detail1.Attempts[1].ID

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
			t.Fatalf("artifacts task1%s status=%d body=%s", query, status, raw)
		}
		var out artifactPage
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode artifacts task1%s: %v body=%s", query, err, raw)
		}
		if out.NextAfter == nil {
			t.Fatalf("artifacts task1%s missing next_after: %s", query, raw)
		}
		return out
	}
	allArtifacts := fetchArtifacts("")
	if allArtifacts.TaskID != task1 || len(allArtifacts.Artifacts) != 2 || *allArtifacts.NextAfter != "" {
		t.Fatalf("artifacts task1 all = %+v", allArtifacts)
	}
	for _, a := range allArtifacts.Artifacts {
		if a.TaskID != task1 || a.Attempt != winningAttemptID || a.Verified ||
			a.Metadata["unverified"] != "true" || a.URI == "ftp://example.com/w38/skip" {
			t.Fatalf("artifact view task1 = %+v", a)
		}
	}
	artPage1 := fetchArtifacts("?limit=1")
	artPage2 := fetchArtifacts("?limit=1&after=" + url.QueryEscape(*artPage1.NextAfter))
	if len(artPage1.Artifacts) != 1 || len(artPage2.Artifacts) != 1 ||
		*artPage2.NextAfter != "" || artPage1.Artifacts[0].ID == artPage2.Artifacts[0].ID {
		t.Fatalf("artifact paging page1=%+v page2=%+v", artPage1, artPage2)
	}

	// Terminal SSE replay for the succeeded task reaches task.succeeded.
	status, stream1 := env.do(http.MethodGet, "/v1/tasks/"+task1+"/events", "", nil)
	if status != http.StatusOK {
		t.Fatalf("events task1 status=%d body=%s", status, stream1)
	}
	lastPos := -1
	for _, ev := range []string{"event: task.created", "event: task.running", "event: task.succeeded"} {
		pos := strings.Index(string(stream1), ev)
		if pos <= lastPos {
			t.Fatalf("SSE task1 missing/out of order at %q:\n%s", ev, stream1)
		}
		lastPos = pos
	}

	// ---- Task 2: exhausted retries → failed, winning is the last attempt ----
	body2 := `{
		"goal": "acceptance w38 exhausted retries",
		"capabilities": {"required": {"os": "linux"}},
		"max_attempts": 2,
		"timeout": "10s",
		"result_format": "text",
		"metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
	}`
	status, created2 := env.postTask(body2, map[string]string{"X-Fleet-Issuer": "w38-ci"})
	if status != http.StatusCreated || created2.ID == "" {
		t.Fatalf("create task2 status=%d task=%+v", status, created2)
	}
	task2 := created2.ID
	var sub2a testutil.SubmittedTurn
	testutil.Eventually(t, 4*time.Second, func() bool {
		got := rt.SubmittedTurns()
		if len(got) >= 3 {
			sub2a = got[2]
			return true
		}
		return false
	})
	env.waitTask(task2, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	_, raw = env.do(http.MethodGet, "/v1/tasks/"+task2, "", nil)
	var running2 w38Detail
	if err := json.Unmarshal(raw, &running2); err != nil || len(running2.Attempts) != 1 {
		t.Fatalf("decode task2 running attempts: err=%v body=%s", err, raw)
	}
	attempt2a := running2.Attempts[0].ID
	fail2a := fmt.Sprintf(`{
		"status": "failed",
		"error": {"code": "provider_overloaded", "message": "busy again", "retryable": true},
		"usage": {"prompt_tokens": %d, "completion_tokens": %d, "total_tokens": %d, "cost_usd": %v},
		"session_id": %q,
		"turn_id": %q
	}`, u3.PromptTokens, u3.CompletionTokens, u3.TotalTokens, u3.CostUSD, sub2a.SessionID, sub2a.Turn.ID)
	status, raw = env.do(http.MethodPost,
		"/v1/tasks/"+task2+"/attempts/"+attempt2a+"/result", fail2a, nil)
	if status != http.StatusOK {
		t.Fatalf("task2 attempt1 callback status=%d body=%s", status, raw)
	}
	var retryResp2 w38UsageResponse
	if err := json.Unmarshal(raw, &retryResp2); err != nil ||
		retryResp2.Task.State != domain.TaskRetryWait ||
		retryResp2.Task.UsageTotal != u3 || retryResp2.Task.UsageWinning != u3 {
		t.Fatalf("task2 retry_wait snapshot = %+v err=%v body=%s", retryResp2.Task, err, raw)
	}

	var sub2b testutil.SubmittedTurn
	testutil.Eventually(t, 4*time.Second, func() bool {
		got := rt.SubmittedTurns()
		if len(got) >= 4 {
			sub2b = got[3]
			return true
		}
		return false
	})
	if sub2b.IdempotencyKey != "fleet-"+task2+"-attempt-2-turn" {
		t.Fatalf("task2 turn2 idempotency key = %q", sub2b.IdempotencyKey)
	}
	env.waitTask(task2, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning && task.Attempts == 2
	})
	_, raw = env.do(http.MethodGet, "/v1/tasks/"+task2, "", nil)
	var running2b w38Detail
	if err := json.Unmarshal(raw, &running2b); err != nil || len(running2b.Attempts) != 2 {
		t.Fatalf("decode task2 attempt2 running: err=%v body=%s", err, raw)
	}
	attempt2b := running2b.Attempts[1].ID
	fail2b := fmt.Sprintf(`{
		"status": "failed",
		"error": {"code": "provider_overloaded", "message": "exhausted", "retryable": true},
		"usage": {"prompt_tokens": %d, "completion_tokens": %d, "total_tokens": %d, "cost_usd": %v},
		"session_id": %q,
		"turn_id": %q
	}`, u4.PromptTokens, u4.CompletionTokens, u4.TotalTokens, u4.CostUSD, sub2b.SessionID, sub2b.Turn.ID)
	status, raw = env.do(http.MethodPost,
		"/v1/tasks/"+task2+"/attempts/"+attempt2b+"/result", fail2b, nil)
	if status != http.StatusOK {
		t.Fatalf("task2 attempt2 callback status=%d body=%s", status, raw)
	}
	w38AssertResponseUsageKeys(t, raw, "task2 failed callback")
	var failedResp w38UsageResponse
	if err := json.Unmarshal(raw, &failedResp); err != nil {
		t.Fatalf("decode task2 failed response: %v body=%s", err, raw)
	}
	wantTotalU3U4 := w38Add(u3, u4)
	if failedResp.Task.State != domain.TaskFailed || failedResp.Task.Result == nil ||
		failedResp.Task.Result.Attempt != 2 || failedResp.Task.Result.Usage != u4 ||
		failedResp.Task.UsageTotal != wantTotalU3U4 || failedResp.Task.UsageWinning != u4 {
		t.Fatalf("task2 failed snapshot = %+v result=%+v", failedResp.Task, failedResp.Task.Result)
	}
	_, raw = env.do(http.MethodGet, "/v1/tasks/"+task2, "", nil)
	w38AssertDetailUsageKeys(t, raw, "task2 failed detail")
	var detail2 w38Detail
	if err := json.Unmarshal(raw, &detail2); err != nil {
		t.Fatalf("decode task2 detail: %v body=%s", err, raw)
	}
	if detail2.Task.State != domain.TaskFailed ||
		detail2.Task.UsageTotal != wantTotalU3U4 || detail2.Task.UsageWinning != u4 ||
		detail2.Task.Result == nil || detail2.Task.Result.Usage != u4 ||
		len(detail2.Attempts) != 2 ||
		detail2.Attempts[0].Usage != u3 || detail2.Attempts[0].State != domain.AttemptFailed ||
		detail2.Attempts[1].Usage != u4 || detail2.Attempts[1].State != domain.AttemptFailed {
		t.Fatalf("task2 detail = %+v attempts=%+v", detail2.Task, detail2.Attempts)
	}

	// ---- Task list pagination exposes the same usage fields and values ----
	type listPage struct {
		Tasks     []json.RawMessage `json:"tasks"`
		NextAfter string            `json:"next_after"`
	}
	seenTasks := map[string]bool{}
	expectedUsage := map[string]struct {
		total   domain.Usage
		winning domain.Usage
	}{
		task1: {wantTotalU1U2, u2},
		task2: {wantTotalU3U4, u4},
	}
	after := ""
	pages := 0
	for {
		q := "/v1/tasks?issuer=w38-ci&limit=1"
		if after != "" {
			q += "&after=" + url.QueryEscape(after)
		}
		status, raw := env.do(http.MethodGet, q, "", nil)
		if status != http.StatusOK {
			t.Fatalf("tasks list%s status=%d body=%s", q, status, raw)
		}
		var page listPage
		if err := json.Unmarshal(raw, &page); err != nil {
			t.Fatalf("decode tasks list%s: %v body=%s", q, err, raw)
		}
		if len(page.Tasks) != 1 {
			t.Fatalf("tasks list%s len=%d body=%s", q, len(page.Tasks), raw)
		}
		var rawItem map[string]any
		if err := json.Unmarshal(page.Tasks[0], &rawItem); err != nil {
			t.Fatalf("decode raw list item: %v", err)
		}
		w38AssertUsageKeys(t, rawItem, "task list item")
		var item w38Task
		if err := json.Unmarshal(page.Tasks[0], &item); err != nil {
			t.Fatalf("decode list item: %v", err)
		}
		want, ok := expectedUsage[item.ID]
		if !ok {
			t.Fatalf("unexpected task %s in issuer list", item.ID)
		}
		if item.UsageTotal != want.total || item.UsageWinning != want.winning {
			t.Fatalf("task list item %s total=%+v winning=%+v want %+v/%+v",
				item.ID, item.UsageTotal, item.UsageWinning, want.total, want.winning)
		}
		if seenTasks[item.ID] {
			t.Fatalf("duplicate task %s across list pages", item.ID)
		}
		seenTasks[item.ID] = true
		pages++
		if page.NextAfter == "" {
			break
		}
		after = page.NextAfter
		if pages > 5 {
			t.Fatalf("task list pagination did not terminate: %v", seenTasks)
		}
	}
	if len(seenTasks) != 2 || pages != 2 {
		t.Fatalf("task list unique=%d pages=%d, want 2/2", len(seenTasks), pages)
	}

	// ---- Task 3: queued task still emits explicit zero usage objects ----
	status, created3 := env.postTask(
		`{"goal":"w38 queued zero usage","capabilities":{"required":{"nonexistent":"yes"}}}`,
		map[string]string{"X-Fleet-Issuer": "w38-zero"})
	if status != http.StatusCreated || created3.ID == "" {
		t.Fatalf("create task3 status=%d task=%+v", status, created3)
	}
	task3 := created3.ID
	status, raw = env.do(http.MethodGet, "/v1/tasks/"+task3, "", nil)
	if status != http.StatusOK {
		t.Fatalf("detail task3 status=%d body=%s", status, raw)
	}
	w38AssertDetailUsageKeys(t, raw, "task3 queued detail")
	var detail3 w38Detail
	if err := json.Unmarshal(raw, &detail3); err != nil {
		t.Fatalf("decode task3: %v body=%s", err, raw)
	}
	if detail3.Task.State != domain.TaskQueued ||
		detail3.Task.UsageTotal != (domain.Usage{}) || detail3.Task.UsageWinning != (domain.Usage{}) {
		t.Fatalf("task3 queued usage = %+v", detail3.Task)
	}
	status, raw = env.do(http.MethodGet, "/v1/tasks?issuer=w38-zero&state=queued", "", nil)
	if status != http.StatusOK {
		t.Fatalf("task3 list status=%d body=%s", status, raw)
	}
	var zeroPage listPage
	if err := json.Unmarshal(raw, &zeroPage); err != nil || len(zeroPage.Tasks) != 1 {
		t.Fatalf("task3 list len=%d err=%v body=%s", len(zeroPage.Tasks), err, raw)
	}
	var zeroItem map[string]any
	if err := json.Unmarshal(zeroPage.Tasks[0], &zeroItem); err != nil {
		t.Fatalf("decode zero list item: %v", err)
	}
	w38AssertUsageKeys(t, zeroItem, "task3 zero list item")

	// ---- Task 4: cancellation chain leaves explicit zero usage and stays terminal ----
	baseSubs := len(rt.SubmittedTurns())
	status, created4 := env.postTask(
		`{"goal":"w38 cancel chain","capabilities":{"required":{"os":"linux"}},"max_attempts":1,"timeout":"10s","result_format":"text"}`,
		map[string]string{"X-Fleet-Issuer": "w38-cancel"})
	if status != http.StatusCreated || created4.ID == "" {
		t.Fatalf("create task4 status=%d task=%+v", status, created4)
	}
	task4 := created4.ID
	var sub4 testutil.SubmittedTurn
	testutil.Eventually(t, 3*time.Second, func() bool {
		got := rt.SubmittedTurns()
		if len(got) > baseSubs {
			sub4 = got[baseSubs]
			return true
		}
		return false
	})
	env.waitTask(task4, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	status, raw = env.do(http.MethodPost, "/v1/tasks/"+task4+"/cancel", "", nil)
	if status != http.StatusAccepted {
		t.Fatalf("cancel task4 status=%d body=%s", status, raw)
	}
	var cancelOut struct {
		CancelledTasks int `json:"cancelled_tasks"`
	}
	if err := json.Unmarshal(raw, &cancelOut); err != nil || cancelOut.CancelledTasks != 1 {
		t.Fatalf("cancel task4 body=%s err=%v", raw, err)
	}
	task4Row := env.storeTask(task4)
	if task4Row.State != domain.TaskCancelled ||
		task4Row.UsageTotal != (domain.Usage{}) || task4Row.UsageWinning != (domain.Usage{}) {
		t.Fatalf("task4 after cancel = %+v", task4Row)
	}
	attempts4 := env.attempts(task4)
	if len(attempts4) != 1 || attempts4[0].State != domain.AttemptLost || attempts4[0].FinishedAt == nil {
		t.Fatalf("task4 attempts after cancel = %+v", attempts4)
	}
	testutil.Eventually(t, 3*time.Second, func() bool {
		sess, ok := rt.Session(sub4.SessionID)
		return rt.CancelCalls() >= 1 && ok && sess.Status == "cancelled"
	})
	versionBefore := task4Row.Version
	status, raw = env.do(http.MethodPost,
		"/v1/tasks/"+task4+"/attempts/"+string(attempts4[0].ID)+"/result",
		`{"status":"succeeded","summary":"late result","usage":{"total_tokens":99}}`, nil)
	if status != http.StatusOK {
		t.Fatalf("task4 late result status=%d body=%s", status, raw)
	}
	w38AssertResponseUsageKeys(t, raw, "task4 late result")
	var lateResp w38UsageResponse
	if err := json.Unmarshal(raw, &lateResp); err != nil {
		t.Fatalf("decode task4 late result: %v body=%s", err, raw)
	}
	if lateResp.Task.State != domain.TaskCancelled || lateResp.Task.Version != versionBefore ||
		lateResp.Task.UsageTotal != (domain.Usage{}) || lateResp.Task.UsageWinning != (domain.Usage{}) {
		t.Fatalf("task4 late result mutated task: %+v", lateResp.Task)
	}
	status, raw = env.do(http.MethodGet, "/v1/tasks/"+task4, "", nil)
	if status != http.StatusOK {
		t.Fatalf("detail task4 status=%d body=%s", status, raw)
	}
	w38AssertDetailUsageKeys(t, raw, "task4 cancelled detail")
	status, raw = env.do(http.MethodPost, "/v1/tasks/"+task4+"/cancel", "", nil)
	if status != http.StatusOK {
		t.Fatalf("second cancel task4 status=%d body=%s", status, raw)
	}
	if err := json.Unmarshal(raw, &cancelOut); err != nil || cancelOut.CancelledTasks != 0 {
		t.Fatalf("second cancel task4 body=%s err=%v", raw, err)
	}
	status, raw = env.do(http.MethodPost, "/v1/tasks/"+task4+"/retry", "", nil)
	if status != http.StatusConflict || decodeWireError(t, raw).Error.Code != "invalid_transition" {
		t.Fatalf("retry cancelled task4 status=%d body=%s", status, raw)
	}

	// ---- Audit chain health, metrics gauge, and tamper visibility ----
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
	status, raw = env.do(http.MethodGet, "/v1/audit/events?after=abc", "", nil)
	if status != http.StatusBadRequest || decodeWireError(t, raw).Error.Code != "invalid_request" {
		t.Fatalf("audit bad after status=%d body=%s", status, raw)
	}

	tamperDB, err := sql.Open("sqlite", "file:"+env.dbPath+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	for _, stmt := range []string{
		`DROP TRIGGER audit_no_update`,
		`UPDATE audit_events SET detail_json='{"tampered":"w38-secret"}' WHERE seq=2`,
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
	if bytes.Contains(raw, []byte("w38-secret")) || bytes.Contains(raw, []byte("tampered")) {
		t.Fatalf("tampered verify leaked detail: %s", raw)
	}
	status, raw = env.do(http.MethodGet, "/v1/metrics", "", nil)
	if status != http.StatusOK ||
		!strings.Contains(string(raw), "fleet_audit_chain_ok 0") ||
		strings.Contains(string(raw), "fleet_audit_chain_ok 1") {
		t.Fatalf("metrics did not flip audit gauge to 0 status=%d body=%s", status, raw)
	}
}
