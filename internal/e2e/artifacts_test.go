package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

type artifactView struct {
	ID        string `json:"id"`
	AttemptID string `json:"attempt_id"`
	Kind      string `json:"kind"`
	URI       string `json:"uri"`
	SHA256    string `json:"sha256"`
	Size      int64  `json:"size"`
	Verified  bool   `json:"verified"`
}

// TestE2EArtifactsPersistedAndServed covers §9.2 end-to-end: a real dispatcher
// talks HTTP to the fake agent-runtime, the final JSON message declares
// artifacts, the results service persists the sanitized references and the
// control-plane API serves them back.
func TestE2EArtifactsPersistedAndServed(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})

	taskID := env.createTaskOK(taskBody("", 1, "5s", "json"), map[string]string{"X-Fleet-Issuer": "ci"})
	sub := env.waitSubmitted(rt, 1, 3*time.Second)[0]

	answer := "done\n```json\n{\"ok\":true,\"artifacts\":[" +
		"{\"kind\":\"file\",\"uri\":\"file:///tmp/e2e/out.json\",\"sha256\":\"abc\",\"size\":11}," +
		"{\"kind\":\"url\",\"uri\":\"https://example.com/log\"}," +
		"{\"kind\":\"evil\",\"uri\":\"ftp://example.com/skip\"}]}\n```"
	if !rt.CompleteTurn(sub.SessionID, sub.Turn.ID, "completed", "stop", "", "", answer) {
		t.Fatal("CompleteTurn failed")
	}

	task := env.waitTask(taskID, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Result == nil || len(task.Result.Artifacts) != 2 {
		t.Fatalf("task result artifacts = %+v", task.Result)
	}

	// The store rows are the durable record; the API view must match them.
	recs, err := env.db.ListArtifacts(context.Background(), domain.TaskID(taskID))
	if err != nil {
		t.Fatalf("ListArtifacts: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("stored artifacts = %d, want 2: %+v", len(recs), recs)
	}
	for _, rec := range recs {
		if rec.URI == "ftp://example.com/skip" {
			t.Fatalf("non-allow-listed artifact persisted: %+v", rec)
		}
		if rec.Verified {
			t.Fatalf("artifact must be unverified: %+v", rec)
		}
		if rec.AttemptID == nil {
			t.Fatalf("artifact missing attempt id: %+v", rec)
		}
	}

	status, raw := env.do(http.MethodGet, "/v1/tasks/"+taskID+"/artifacts", "", nil)
	if status != http.StatusOK {
		t.Fatalf("artifacts status = %d body = %s", status, raw)
	}
	var out struct {
		TaskID    string         `json:"task_id"`
		Artifacts []artifactView `json:"artifacts"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode artifacts %q: %v", raw, err)
	}
	if out.TaskID != taskID || len(out.Artifacts) != 2 {
		t.Fatalf("api artifacts = %+v", out)
	}
	// Rows share a millisecond timestamp, so ordering between them is by id;
	// look the file reference up by URI instead of assuming a position.
	var file *artifactView
	for i := range out.Artifacts {
		if out.Artifacts[i].URI == "file:///tmp/e2e/out.json" {
			file = &out.Artifacts[i]
		}
	}
	if file == nil {
		t.Fatalf("file artifact missing: %+v", out.Artifacts)
	}
	if file.SHA256 != "abc" || file.Size != 11 {
		t.Fatalf("file artifact = %+v", file)
	}
	if file.ID == "" || file.AttemptID == "" || file.Verified {
		t.Fatalf("file artifact view = %+v", file)
	}
}

// TestE2EArtifactsPaginationOverHTTP covers the W-31 pagination contract on a
// live control-plane server: two declared references, limit=1, and the
// next_after cursor walks them without repeats or gaps.
func TestE2EArtifactsPaginationOverHTTP(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})

	taskID := env.createTaskOK(taskBody("", 1, "5s", "json"), map[string]string{"X-Fleet-Issuer": "ci"})
	sub := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	answer := "done\n```json\n{\"ok\":true,\"artifacts\":[" +
		"{\"kind\":\"file\",\"uri\":\"file:///tmp/e2e/page-a\"}," +
		"{\"kind\":\"url\",\"uri\":\"https://example.com/page-b\"}]}\n```"
	if !rt.CompleteTurn(sub.SessionID, sub.Turn.ID, "completed", "stop", "", "", answer) {
		t.Fatal("CompleteTurn failed")
	}
	env.waitTask(taskID, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})

	type page struct {
		Artifacts []artifactView `json:"artifacts"`
		NextAfter string         `json:"next_after"`
	}
	status, raw := env.do(http.MethodGet, "/v1/tasks/"+taskID+"/artifacts?limit=1", "", nil)
	if status != http.StatusOK {
		t.Fatalf("first page status = %d body = %s", status, raw)
	}
	var first page
	if err := json.Unmarshal(raw, &first); err != nil {
		t.Fatalf("decode first page %q: %v", raw, err)
	}
	if len(first.Artifacts) != 1 || first.NextAfter != first.Artifacts[0].ID {
		t.Fatalf("first page = %+v", first)
	}

	status, raw = env.do(http.MethodGet,
		"/v1/tasks/"+taskID+"/artifacts?limit=1&after="+first.NextAfter, "", nil)
	if status != http.StatusOK {
		t.Fatalf("second page status = %d body = %s", status, raw)
	}
	var second page
	if err := json.Unmarshal(raw, &second); err != nil {
		t.Fatalf("decode second page %q: %v", raw, err)
	}
	if len(second.Artifacts) != 1 || second.NextAfter != "" {
		t.Fatalf("second page = %+v", second)
	}
	if second.Artifacts[0].ID == first.Artifacts[0].ID {
		t.Fatalf("pages repeated row %s", first.Artifacts[0].ID)
	}

	status, raw = env.do(http.MethodGet, "/v1/tasks/"+taskID+"/artifacts?after=art_bogus", "", nil)
	if status != http.StatusBadRequest {
		t.Fatalf("bogus cursor status = %d body = %s", status, raw)
	}
}
