package contract

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/audit"
	"github.com/medivhc/agent-fleet/internal/domain"
)

type pageIDs struct {
	Items []struct {
		ID string `json:"id"`
	} `json:"-"`
	NextAfter string `json:"next_after"`
}

func fetchTaskPage(t *testing.T, env *contractEnv, query string) ([]string, string) {
	t.Helper()
	rec := doReq(env.srv, http.MethodGet, "/v1/tasks"+query, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/tasks%s status = %d body = %s", query, rec.Code, rec.Body.String())
	}
	var page struct {
		Tasks []struct {
			ID string `json:"id"`
		} `json:"tasks"`
		NextAfter string `json:"next_after"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatalf("decode task page: %v body=%s", err, rec.Body.String())
	}
	ids := make([]string, 0, len(page.Tasks))
	for _, item := range page.Tasks {
		ids = append(ids, item.ID)
	}
	return ids, page.NextAfter
}

func fetchArtifactPage(t *testing.T, env *contractEnv, taskID, query string) ([]string, string, map[string]json.RawMessage) {
	t.Helper()
	rec := doReq(env.srv, http.MethodGet, "/v1/tasks/"+taskID+"/artifacts"+query, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET artifacts%s status = %d body = %s", query, rec.Code, rec.Body.String())
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode artifacts map: %v", err)
	}
	var page struct {
		Artifacts []struct {
			ID string `json:"id"`
		} `json:"artifacts"`
		NextAfter string `json:"next_after"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatalf("decode artifact page: %v body=%s", err, rec.Body.String())
	}
	ids := make([]string, 0, len(page.Artifacts))
	for _, item := range page.Artifacts {
		ids = append(ids, item.ID)
	}
	return ids, page.NextAfter, raw
}

func fetchAuditPage(t *testing.T, env *contractEnv, query string) ([]int64, int64, map[string]json.RawMessage) {
	t.Helper()
	rec := doReq(env.srv, http.MethodGet, "/v1/audit/events"+query, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/audit/events%s status = %d body = %s", query, rec.Code, rec.Body.String())
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode audit map: %v", err)
	}
	var page struct {
		Events []struct {
			Seq int64 `json:"seq"`
		} `json:"events"`
		NextAfter int64 `json:"next_after"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatalf("decode audit page: %v body=%s", err, rec.Body.String())
	}
	seqs := make([]int64, 0, len(page.Events))
	for _, item := range page.Events {
		seqs = append(seqs, item.Seq)
	}
	return seqs, page.NextAfter, raw
}

func assertJSONArray(t *testing.T, raw map[string]json.RawMessage, key string) {
	t.Helper()
	value, ok := raw[key]
	if !ok {
		t.Fatalf("response missing %q: %v", key, raw)
	}
	if trimmed := strings.TrimSpace(string(value)); !strings.HasPrefix(trimmed, "[") {
		t.Fatalf("%q is not a JSON array: %s", key, trimmed)
	}
}

// TestLimitValidationConsistentAcrossListEndpoints covers §12.1 pagination
// validation on every list endpoint: a non-positive or non-integer limit is
// 400 invalid_request, while larger values are accepted and clamped later.
func TestLimitValidationConsistentAcrossListEndpoints(t *testing.T) {
	env := newContractEnv(t, "")
	created := createTask(t, env.srv, `{"goal":"limit matrix"}`, nil)

	endpoints := []struct {
		name string
		path string
	}{
		{"tasks", "/v1/tasks"},
		{"artifacts", "/v1/tasks/" + created + "/artifacts"},
		{"audit events", "/v1/audit/events"},
	}

	for _, ep := range endpoints {
		t.Run(ep.name, func(t *testing.T) {
			for _, bad := range []string{"limit=0", "limit=-1", "limit=abc", "limit=1.5"} {
				rec := doReq(env.srv, http.MethodGet, ep.path+"?"+bad, "", nil)
				envl := requireErrorEnvelope(t, rec, http.StatusBadRequest, "invalid_request")
				if *envl.Error.Retryable {
					t.Fatalf("%s retryable = true, want false", bad)
				}
			}
			for _, good := range []string{"", "limit=1", "limit=50", "limit=200", "limit=9999"} {
				path := ep.path
				if good != "" {
					path += "?" + good
				}
				rec := doReq(env.srv, http.MethodGet, path, "", nil)
				if rec.Code != http.StatusOK {
					t.Fatalf("%s status = %d body = %s", path, rec.Code, rec.Body.String())
				}
				if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
					t.Fatalf("%s Content-Type = %q", path, ct)
				}
				var raw map[string]json.RawMessage
				if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
					t.Fatalf("%s body is not JSON: %v", path, err)
				}
				key := map[string]string{"tasks": "tasks", "artifacts": "artifacts", "audit events": "events"}[ep.name]
				assertJSONArray(t, raw, key)
			}
		})
	}

	// Artifacts documents that next_after is always present (empty string
	// means the end), independent of the query's limit value.
	_, next, raw := fetchArtifactPage(t, env, created, "")
	if _, present := raw["next_after"]; !present {
		t.Fatalf("artifacts response missing next_after: %v", raw)
	}
	if next != "" {
		t.Fatalf("empty artifacts next_after = %q, want empty string", next)
	}
	// The audit listing carries a numeric sequence cursor.
	_, auditNext, auditRaw := fetchAuditPage(t, env, "")
	if _, present := auditRaw["next_after"]; !present {
		t.Fatalf("audit response missing next_after: %v", auditRaw)
	}
	if auditNext <= 0 {
		t.Fatalf("audit next_after = %d, want positive sequence", auditNext)
	}
}

// TestTaskListDefaultAndCap exercises the documented default page size (50)
// and maximum page size (200) through the HTTP endpoint.
func TestTaskListDefaultAndCap(t *testing.T) {
	env := newContractEnv(t, "")
	ctx := context.Background()
	base := time.Unix(1_700_000_000, 0).UTC()
	for i := 0; i < 205; i++ {
		id := domain.TaskID(fmt.Sprintf("tsk_seed_%03d", i))
		at := base.Add(time.Duration(i) * time.Millisecond)
		task := domain.Task{
			ID: id, RootID: id, Issuer: "seed", Source: "api", Goal: "seed",
			State: domain.TaskQueued, MaxAttempts: 3, Timeout: 30 * time.Minute,
			ResultFormat: "text", Aggregation: "none", CreatedAt: at, UpdatedAt: at, Version: 1,
		}
		if _, created, err := env.db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil || !created {
			t.Fatalf("seed task %d: created=%v err=%v", i, created, err)
		}
	}

	first, next := fetchTaskPage(t, env, "")
	if len(first) != 50 {
		t.Fatalf("default page len = %d, want 50", len(first))
	}
	if next == "" {
		t.Fatal("default page missing next_after")
	}

	capPage, capNext := fetchTaskPage(t, env, "?limit=9999")
	if len(capPage) != 200 {
		t.Fatalf("capped page len = %d, want 200", len(capPage))
	}
	if capNext == "" {
		t.Fatal("capped page missing next_after")
	}
	rest, restNext := fetchTaskPage(t, env, "?limit=9999&after="+url.QueryEscape(capNext))
	if len(rest) != 5 || restNext != "" {
		t.Fatalf("tail page len=%d next=%q, want 5 and empty", len(rest), restNext)
	}
	seen := make(map[string]bool, 205)
	for _, group := range [][]string{capPage, rest} {
		for _, id := range group {
			if seen[id] {
				t.Fatalf("duplicate task %s across pages", id)
			}
			seen[id] = true
		}
	}
	if len(seen) != 205 {
		t.Fatalf("unique tasks = %d, want 205", len(seen))
	}
	for i := 0; i < len(first); i++ {
		for j := i + 1; j < len(first); j++ {
			if first[i] == first[j] {
				t.Fatalf("duplicate task %s in default page", first[i])
			}
		}
	}
}

// TestArtifactListDefaultAndCap checks the same default/cap semantics on the
// artifacts endpoint with more than 200 references spread over attempts.
func TestArtifactListDefaultAndCap(t *testing.T) {
	env := newContractEnv(t, "")
	ctx := context.Background()
	taskID := createTask(t, env.srv, `{"goal":"artifact cap"}`, nil)
	now := time.Now().UTC()
	if err := env.db.UpsertNode(ctx, domain.Node{
		ID: "node-a", Status: domain.NodeHealthy, MaxConcurrent: 8, Weight: 1,
		LastHeartbeat: now, RegisteredAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	for attemptNo := 1; attemptNo <= 4; attemptNo++ {
		attemptID := domain.AttemptID(fmt.Sprintf("att_seed_%d", attemptNo))
		if err := env.db.CreateAttempt(ctx, domain.Attempt{
			ID: attemptID, TaskID: domain.TaskID(taskID), Number: attemptNo,
			NodeID: "node-a", State: domain.AttemptRunning,
			IdempotencyKey: fmt.Sprintf("%s:%d", taskID, attemptNo),
			CreatedAt:      now, UpdatedAt: now,
		}); err != nil {
			t.Fatalf("CreateAttempt %d: %v", attemptNo, err)
		}
		refs := make([]domain.ArtifactRef, 0, 64)
		for i := 0; i < 64; i++ {
			refs = append(refs, domain.ArtifactRef{
				Kind: "file", URI: fmt.Sprintf("file:///tmp/contract-%d-%d", attemptNo, i),
			})
		}
		if n, err := env.db.PutArtifacts(ctx, domain.TaskID(taskID), attemptID, refs); err != nil || n != 64 {
			t.Fatalf("PutArtifacts attempt %d = (%d, %v)", attemptNo, n, err)
		}
	}

	def, defNext, _ := fetchArtifactPage(t, env, taskID, "")
	if len(def) != 50 || defNext != def[49] {
		t.Fatalf("default artifacts len=%d next=%q, want 50 and last id", len(def), defNext)
	}
	capPage, capNext, _ := fetchArtifactPage(t, env, taskID, "?limit=9999")
	if len(capPage) != 200 || capNext != capPage[199] {
		t.Fatalf("capped artifacts len=%d next=%q, want 200 and last id", len(capPage), capNext)
	}
	rest, restNext, _ := fetchArtifactPage(t, env, taskID, "?limit=9999&after="+url.QueryEscape(capNext))
	if len(rest) != 56 || restNext != "" {
		t.Fatalf("artifact tail len=%d next=%q, want 56 and empty", len(rest), restNext)
	}
	seen := make(map[string]bool, 256)
	for _, group := range [][]string{capPage, rest} {
		for _, id := range group {
			if seen[id] {
				t.Fatalf("duplicate artifact %s across pages", id)
			}
			seen[id] = true
		}
	}
	if len(seen) != 256 {
		t.Fatalf("unique artifacts = %d, want 256", len(seen))
	}
	for i := 0; i < len(def); i++ {
		for j := i + 1; j < len(def); j++ {
			if def[i] == def[j] {
				t.Fatalf("duplicate artifact %s in default page", def[i])
			}
		}
	}
}

// TestAuditListDefaultCapAndCursor covers the audit listing's limit and
// numeric after cursor contract.
func TestAuditListDefaultCapAndCursor(t *testing.T) {
	env := newContractEnv(t, "")
	ctx := context.Background()
	for i := 0; i < 205; i++ {
		if err := env.audit.Append(ctx, audit.Event{Actor: "tester", Action: "contract.ping"}); err != nil {
			t.Fatalf("audit.Append %d: %v", i, err)
		}
	}

	def, defNext, _ := fetchAuditPage(t, env, "")
	if len(def) != 50 || defNext != 50 {
		t.Fatalf("default audit page len=%d next=%d, want 50 and 50", len(def), defNext)
	}
	capPage, capNext, _ := fetchAuditPage(t, env, "?limit=9999")
	if len(capPage) != 200 || capNext != 200 {
		t.Fatalf("capped audit page len=%d next=%d, want 200 and 200", len(capPage), capNext)
	}
	if capPage[0] != 1 || capPage[199] != 200 {
		t.Fatalf("capped audit seq range = [%d..%d], want [1..200]", capPage[0], capPage[199])
	}
	tail, tailNext, _ := fetchAuditPage(t, env, "?after=200&limit=9999")
	if len(tail) != 5 || tailNext != 205 || tail[0] != 201 || tail[4] != 205 {
		t.Fatalf("audit tail len=%d next=%d first=%v, want 5/205/201", len(tail), tailNext, tail)
	}
	empty, emptyNext, emptyRaw := fetchAuditPage(t, env, "?after=205")
	if len(empty) != 0 || emptyNext != 205 {
		t.Fatalf("audit empty tail len=%d next=%d, want 0/205", len(empty), emptyNext)
	}
	assertJSONArray(t, emptyRaw, "events")
}

// TestInvalidCursorsMapPerEndpoint pins the cursor error-code split: ID
// cursors on tasks/artifacts return 400 invalid_cursor, while the audit
// listing's numeric after cursor returns 400 invalid_request when malformed.
func TestInvalidCursorsMapPerEndpoint(t *testing.T) {
	env := newContractEnv(t, "")
	taskID := createTask(t, env.srv, `{"goal":"cursor errors"}`, nil)

	for _, path := range []string{
		"/v1/tasks?after=tsk_missing",
		"/v1/tasks/" + taskID + "/artifacts?after=art_missing",
	} {
		rec := doReq(env.srv, http.MethodGet, path, "", nil)
		envl := requireErrorEnvelope(t, rec, http.StatusBadRequest, "invalid_cursor")
		if *envl.Error.Retryable {
			t.Fatalf("%s retryable = true, want false", path)
		}
	}
	for _, path := range []string{"/v1/audit/events?after=abc", "/v1/audit/events?after=-1"} {
		rec := doReq(env.srv, http.MethodGet, path, "", nil)
		envl := requireErrorEnvelope(t, rec, http.StatusBadRequest, "invalid_request")
		if *envl.Error.Retryable {
			t.Fatalf("%s retryable = true, want false", path)
		}
	}

	// A valid cursor at the end of the task list is an empty page, not an
	// error, and the array stays [] rather than null.
	rec := doReq(env.srv, http.MethodGet, "/v1/tasks?after="+url.QueryEscape(taskID), "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid tail cursor status = %d body = %s", rec.Code, rec.Body.String())
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatal(err)
	}
	var page struct {
		Tasks []json.RawMessage `json:"tasks"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Tasks) != 0 {
		t.Fatalf("tail page tasks = %s, want empty", rec.Body.String())
	}
	assertJSONArray(t, raw, "tasks")
}
