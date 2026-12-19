package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/medivhc/agent-fleet/internal/audit"
	"github.com/medivhc/agent-fleet/internal/clock"
	"github.com/medivhc/agent-fleet/internal/id"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/store"
)

func TestBearerAuthAndRequestID(t *testing.T) {
	srv := New(Deps{Version: "test", AuthToken: "s3cret"})

	// Health and version stay public; both carry X-Request-ID.
	for _, path := range []string{"/v1/healthz", "/v1/version"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Request-ID", "req-123")
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d", path, rec.Code)
		}
		if got := rec.Header().Get("X-Request-ID"); got != "req-123" {
			t.Fatalf("%s X-Request-ID = %q", path, got)
		}
	}

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/nodes", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d, want 401", rec.Code)
	}
	if got := rec.Header().Get("WWW-Authenticate"); !strings.HasPrefix(got, "Bearer") {
		t.Fatalf("WWW-Authenticate = %q", got)
	}
	if rec.Header().Get("X-Request-ID") == "" {
		t.Fatal("generated X-Request-ID missing")
	}
	var body errorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Error.Code != "unauthorized" {
		t.Fatalf("code = %q", body.Error.Code)
	}

	wrong := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/nodes", nil)
	req.Header.Set("Authorization", "Bearer wrong")
	srv.Handler().ServeHTTP(wrong, req)
	if wrong.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token status = %d", wrong.Code)
	}

	ok := httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/v1/nodes", nil)
	req.Header.Set("Authorization", "Bearer s3cret")
	srv.Handler().ServeHTTP(ok, req)
	if ok.Code == http.StatusUnauthorized {
		t.Fatalf("valid token rejected: %d", ok.Code)
	}
}

func openAPIDB(t *testing.T) *store.DB {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "api.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestMaxQueueReturns503AndReplaysIdempotency(t *testing.T) {
	db := openAPIDB(t)
	resSvc := results.New(results.Deps{Store: db})
	srv := New(Deps{Store: db, Results: resSvc, IDs: id.New(), Version: "test", MaxQueue: 1})
	headers := map[string]string{"Idempotency-Key": "k1"}

	first := doJSON(t, srv, http.MethodPost, "/v1/tasks", taskBody, headers)
	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d body = %s", first.Code, first.Body.String())
	}
	replay := doJSON(t, srv, http.MethodPost, "/v1/tasks", taskBody, headers)
	if replay.Code != http.StatusOK {
		t.Fatalf("replay when full status = %d body = %s", replay.Code, replay.Body.String())
	}
	second := doJSON(t, srv, http.MethodPost, "/v1/tasks", `{"goal":"another"}`, nil)
	if second.Code != http.StatusServiceUnavailable {
		t.Fatalf("second status = %d body = %s", second.Code, second.Body.String())
	}
	if second.Header().Get("Retry-After") != "5" {
		t.Fatalf("Retry-After = %q", second.Header().Get("Retry-After"))
	}
	body := decode[errorBody](t, second)
	if body.Error.Code != "queue_full" || !body.Error.Retryable {
		t.Fatalf("queue full body = %+v", body.Error)
	}
}

func TestAuditChainEndpointsAndTaskAudit(t *testing.T) {
	db := openAPIDB(t)
	resSvc := results.New(results.Deps{Store: db})
	rec := audit.New(db, clock.System{})
	srv := New(Deps{Store: db, Results: resSvc, Audit: rec, IDs: id.New(), Version: "test"})

	rec1 := doJSON(t, srv, http.MethodPost, "/v1/tasks", taskBody, map[string]string{"X-Fleet-Issuer": "alice"})
	if rec1.Code != http.StatusCreated {
		t.Fatalf("create status = %d body = %s", rec1.Code, rec1.Body.String())
	}
	created := decode[taskCreatedResponse](t, rec1)
	cancel := doJSON(t, srv, http.MethodPost, "/v1/tasks/"+created.ID+"/cancel", "", map[string]string{"X-Fleet-Issuer": "bob"})
	if cancel.Code != http.StatusAccepted {
		t.Fatalf("cancel status = %d body = %s", cancel.Code, cancel.Body.String())
	}

	verify := doJSON(t, srv, http.MethodGet, "/v1/audit/verify", "", nil)
	if verify.Code != http.StatusOK {
		t.Fatalf("verify status = %d body = %s", verify.Code, verify.Body.String())
	}
	var vres struct {
		OK        bool   `json:"ok"`
		Events    int64  `json:"events"`
		HeadHash  string `json:"head_hash"`
		BrokenSeq int64  `json:"broken_seq"`
	}
	if err := json.Unmarshal(verify.Body.Bytes(), &vres); err != nil {
		t.Fatal(err)
	}
	if !vres.OK || vres.Events != 2 || vres.HeadHash == "" || vres.BrokenSeq != 0 {
		t.Fatalf("verify = %+v", vres)
	}

	list := doJSON(t, srv, http.MethodGet, "/v1/audit/events?after=0&limit=10", "", nil)
	if list.Code != http.StatusOK {
		t.Fatalf("list status = %d body = %s", list.Code, list.Body.String())
	}
	var lres struct {
		Events []auditEventView `json:"events"`
		Next   int64            `json:"next_after"`
	}
	if err := json.Unmarshal(list.Body.Bytes(), &lres); err != nil {
		t.Fatal(err)
	}
	if len(lres.Events) != 2 || lres.Next != 2 {
		t.Fatalf("events len=%d next=%d", len(lres.Events), lres.Next)
	}
	if lres.Events[0].Action != "task.create" || lres.Events[0].Actor != "alice" ||
		lres.Events[0].TaskID == nil || *lres.Events[0].TaskID != created.ID {
		t.Fatalf("first audit = %+v", lres.Events[0])
	}
	if strings.Contains(string(lres.Events[0].Detail), "fix the login endpoint") {
		t.Fatalf("audit detail leaked goal body: %s", lres.Events[0].Detail)
	}
	if !strings.Contains(string(lres.Events[0].Detail), "goal_sha256") {
		t.Fatalf("audit detail missing goal hash: %s", lres.Events[0].Detail)
	}
	if lres.Events[1].Action != "task.cancel" || lres.Events[1].Actor != "bob" {
		t.Fatalf("second audit = %+v", lres.Events[1])
	}
}

func TestAuditEndpointsUnavailable(t *testing.T) {
	srv := New(Deps{})
	for _, path := range []string{"/v1/audit/verify", "/v1/audit/events"} {
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s status = %d, want 503", path, rec.Code)
		}
	}
}

func TestRequestLoggingOmitsTokenAndRecordsStatus(t *testing.T) {
	var buf strings.Builder
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	srv := New(Deps{Version: "test", AuthToken: "super-secret-token", Logger: log})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/nodes?access_token=leak", nil)
	req.Header.Set("Authorization", "Bearer wrong-token-value")
	req.Header.Set("X-Request-ID", "req-log-1")
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d", rec.Code)
	}
	line := buf.String()
	for _, want := range []string{"http request", "request_id=req-log-1", "method=GET", "path=/v1/nodes", "status=401"} {
		if !strings.Contains(line, want) {
			t.Fatalf("log %q missing %q", line, want)
		}
	}
	for _, secret := range []string{"super-secret-token", "wrong-token-value", "access_token", "leak"} {
		if strings.Contains(line, secret) {
			t.Fatalf("log leaked %q: %s", secret, line)
		}
	}
}
