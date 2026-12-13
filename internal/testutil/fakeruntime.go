package testutil

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/medivhc/agent-fleet/internal/runtime"
)

// FakeRuntime is a minimal httptest agent-runtime. W-02 serves health/version;
// W-12 extends it with sessions, turns, messages and SSE failure modes.
type FakeRuntime struct {
	Server  *httptest.Server
	Version runtime.RuntimeVersion
}

// NewFakeRuntime starts a fake runtime and registers cleanup.
func NewFakeRuntime(t *testing.T) *FakeRuntime {
	t.Helper()
	f := &FakeRuntime{Version: runtime.RuntimeVersion{Version: "fake", SchemaVersion: 1}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /v1/version", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, f.Version)
	})
	mux.HandleFunc("/v1/", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusNotImplemented, map[string]any{
			"error": map[string]any{
				"code":      "not_implemented",
				"message":   r.Method + " " + r.URL.Path + " is not modelled yet (W-12)",
				"retryable": false,
			},
		})
	})
	f.Server = httptest.NewServer(mux)
	t.Cleanup(f.Server.Close)
	return f
}

// URL returns the fake runtime base URL with no trailing slash.
func (f *FakeRuntime) URL() string { return f.Server.URL }

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
