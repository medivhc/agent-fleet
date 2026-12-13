package agentruntime

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/medivhc/agent-fleet/internal/runtime"
)

func TestHealthAndVersion(t *testing.T) {
	var (
		mu      sync.Mutex
		gotAuth string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuth = r.Header.Get("Authorization")
		mu.Unlock()
		switch r.URL.Path {
		case "/v1/healthz":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/v1/version":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"version":"1.2.3","commit":"abc","schema_version":7,"goos":"linux","goarch":"arm64"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c, err := New(Options{BaseURL: srv.URL + "/", Token: "secret"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := c.Health(context.Background()); err != nil {
		t.Fatalf("Health: %v", err)
	}
	v, err := c.Version(context.Background())
	if err != nil {
		t.Fatalf("Version: %v", err)
	}
	if v.Version != "1.2.3" || v.Commit != "abc" || v.SchemaVersion != 7 {
		t.Fatalf("version = %+v", v)
	}
	if v.GOOS != "linux" || v.GOARCH != "arm64" {
		t.Fatalf("platform = %s/%s", v.GOOS, v.GOARCH)
	}
	mu.Lock()
	auth := gotAuth
	mu.Unlock()
	if auth != "Bearer secret" {
		t.Fatalf("Authorization = %q", auth)
	}
}

func TestHealthMapsErrorEnvelope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"code":"unauthorized","message":"bad token"}}`))
	}))
	defer srv.Close()

	c, err := New(Options{BaseURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	err = c.Health(context.Background())
	var httpErr *runtime.HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("err = %v, want *runtime.HTTPError", err)
	}
	if httpErr.Status != http.StatusUnauthorized {
		t.Fatalf("status = %d", httpErr.Status)
	}
	if httpErr.Code != "unauthorized" || httpErr.Message != "bad token" {
		t.Fatalf("code/message = %q/%q", httpErr.Code, httpErr.Message)
	}
}
