package agentruntime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/runtime"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

func TestExportImportSessionRoundTrip(t *testing.T) {
	fake := testutil.NewFakeRuntime(t)
	fake.SeedSession("ses_old", runtime.Session{
		Provider: "openai", Model: "gpt-x", Workspace: "/ws/old",
		Metadata: map[string]string{"task_id": "tsk_1", "node_id": "node-a"},
		Usage:    domain.Usage{PromptTokens: 3, CompletionTokens: 4, TotalTokens: 7},
	}, runtime.Message{Seq: 1, Role: "user", Content: "hello"})
	c, err := New(Options{BaseURL: fake.URL()})
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := c.ExportSession(context.Background(), "ses_old")
	if err != nil {
		t.Fatalf("ExportSession: %v", err)
	}
	if bundle.Version != runtime.SessionBundleVersion || bundle.TaskID != "tsk_1" ||
		bundle.SourceNode != "node-a" || bundle.Session.Provider != "openai" ||
		len(bundle.Messages) != 1 || bundle.Workspace.Mode != "shared" ||
		bundle.Workspace.Ref != "/ws/old" || bundle.Usage.TotalTokens != 7 {
		t.Fatalf("bundle = %+v", bundle)
	}

	imported, err := c.ImportSession(context.Background(), bundle, "tsk_1:2:migrate:import")
	if err != nil {
		t.Fatalf("ImportSession: %v", err)
	}
	if imported.ID == "" || imported.ID == "ses_old" || imported.Provider != "openai" {
		t.Fatalf("imported session = %+v", imported)
	}
	if fake.ExportCalls() != 1 {
		t.Fatalf("export calls = %d", fake.ExportCalls())
	}
	ids := fake.ImportedSessions()
	if len(ids) != 1 || ids[0] != imported.ID {
		t.Fatalf("imported sessions = %v", ids)
	}

	// The same Idempotency-Key must reuse the imported session.
	again, err := c.ImportSession(context.Background(), bundle, "tsk_1:2:migrate:import")
	if err != nil {
		t.Fatalf("replay ImportSession: %v", err)
	}
	if again.ID != imported.ID {
		t.Fatalf("replay session = %s, want %s", again.ID, imported.ID)
	}
	if n := len(fake.ImportedSessions()); n != 1 {
		t.Fatalf("replay created %d sessions", n)
	}
}

func TestPhysicalMigrationUnsupported(t *testing.T) {
	fake := testutil.NewFakeRuntime(t)
	fake.SeedSession("ses_old", runtime.Session{Workspace: "/ws"})
	fake.SetExportUnsupported(true)
	fake.SetImportUnsupported(true)
	c, err := New(Options{BaseURL: fake.URL()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExportSession(context.Background(), "ses_old"); !errors.Is(err, runtime.ErrPhysicalUnsupported) {
		t.Fatalf("export err = %v", err)
	}
	if _, err := c.ImportSession(context.Background(), runtime.SessionBundle{Version: 1}, "k"); !errors.Is(err, runtime.ErrPhysicalUnsupported) {
		t.Fatalf("import err = %v", err)
	}
}

func TestExportMissingSessionIsNotFoundNotUnsupported(t *testing.T) {
	fake := testutil.NewFakeRuntime(t)
	c, err := New(Options{BaseURL: fake.URL()})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.ExportSession(context.Background(), "ses_missing")
	if errors.Is(err, runtime.ErrPhysicalUnsupported) {
		t.Fatalf("missing session misclassified as unsupported: %v", err)
	}
	var herr *runtime.HTTPError
	if !errors.As(err, &herr) || herr.Status != http.StatusNotFound || herr.Code != "session_not_found" {
		t.Fatalf("err = %v", err)
	}
}

func TestImportSessionAcceptsResponseShapes(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"id-only", `{"id":"ses_1"}`},
		{"envelope", `{"id":"ses_1","session":{"id":"ses_1","provider":"openai","model":"gpt-x"}}`},
		{"bare-session", `{"id":"ses_1","provider":"openai","model":"gpt-x","workspace":"/ws"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gotKey string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotKey = r.Header.Get("Idempotency-Key")
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			c, err := New(Options{BaseURL: srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			sess, err := c.ImportSession(context.Background(), runtime.SessionBundle{Version: 1}, "idem-1")
			if err != nil {
				t.Fatalf("ImportSession: %v", err)
			}
			if sess.ID != "ses_1" {
				t.Fatalf("session = %+v", sess)
			}
			if gotKey != "idem-1" {
				t.Fatalf("Idempotency-Key = %q", gotKey)
			}
		})
	}
}

func TestExportRejectsNewerBundleVersion(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(runtime.SessionBundle{Version: runtime.SessionBundleVersion + 1})
	}))
	defer srv.Close()
	c, err := New(Options{BaseURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExportSession(context.Background(), "ses_1"); err == nil {
		t.Fatal("expected newer bundle version to be rejected")
	}
}
