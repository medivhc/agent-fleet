package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHealthz(t *testing.T) {
	srv := New(Deps{Version: "test"})
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/healthz", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["status"] != "ok" {
		t.Fatalf("body = %v", body)
	}
}

func TestVersion(t *testing.T) {
	srv := New(Deps{Version: "1.2.3", Commit: "abc123", BuildDate: "2026-12-20T00:00:00Z"})
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/version", nil))

	var body versionResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Version != "1.2.3" || body.Commit != "abc123" || body.BuildDate != "2026-12-20T00:00:00Z" {
		t.Fatalf("body = %+v", body)
	}
	if body.SchemaVersion != 0 {
		t.Fatalf("schema_version without a store = %d, want 0", body.SchemaVersion)
	}
}

func TestVersionReportsSchemaVersion(t *testing.T) {
	srv, _ := newTaskServer(t)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/version", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body = %s", rec.Code, rec.Body.String())
	}
	var body versionResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.SchemaVersion <= 0 {
		t.Fatalf("schema_version = %d, want the highest applied migration", body.SchemaVersion)
	}
	if body.Version != "test" {
		t.Fatalf("version = %q", body.Version)
	}
}

func TestUnimplementedEndpointReturnsTyped501(t *testing.T) {
	srv := New(Deps{})
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/nope", nil))

	if rec.Code != http.StatusNotImplemented {
		t.Fatalf("status = %d, want 501", rec.Code)
	}
	var body errorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Error.Code != "not_implemented" {
		t.Fatalf("code = %q", body.Error.Code)
	}
}
