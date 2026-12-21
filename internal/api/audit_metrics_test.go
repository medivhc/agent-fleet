package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/medivhc/agent-fleet/internal/audit"
	"github.com/medivhc/agent-fleet/internal/obs"
)

// stubAuditRecorder lets the HTTP test drive both verify outcomes without
// tampering with the append-only SQLite trigger; the store-level tamper path is
// covered by store's own tests.
type stubAuditRecorder struct {
	res audit.VerifyResult
	err error
}

func (s *stubAuditRecorder) Append(context.Context, audit.Event) error { return nil }
func (s *stubAuditRecorder) List(context.Context, int64, int) ([]audit.Event, int64, error) {
	return nil, 0, nil
}
func (s *stubAuditRecorder) Verify(context.Context) (audit.VerifyResult, error) {
	return s.res, s.err
}

func TestAuditVerifyPublishesChainGauge(t *testing.T) {
	rec := &stubAuditRecorder{res: audit.VerifyResult{OK: true, Events: 2, HeadHash: "abc"}}
	metrics := obs.NewPrometheusMetrics()
	srv := New(Deps{Audit: rec, Metrics: metrics})

	verify := func() map[string]any {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/v1/audit/verify", nil)
		out := httptest.NewRecorder()
		srv.Handler().ServeHTTP(out, req)
		if out.Code != http.StatusOK {
			t.Fatalf("verify status = %d body = %s", out.Code, out.Body.String())
		}
		var body map[string]any
		if err := json.Unmarshal(out.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode verify: %v", err)
		}
		return body
	}
	renderMetrics := func() string {
		t.Helper()
		var buf bytes.Buffer
		metrics.Render(&buf)
		return buf.String()
	}

	body := verify()
	if body["ok"] != true {
		t.Fatalf("verify body = %v, want ok=true", body)
	}
	if got := renderMetrics(); !strings.Contains(got, "fleet_audit_chain_ok 1") {
		t.Fatalf("metrics missing healthy audit gauge: %s", got)
	}

	rec.res = audit.VerifyResult{OK: false, Events: 1, BrokenSeq: 3, Reason: "hash mismatch"}
	body = verify()
	if body["ok"] != false || body["broken_seq"] != float64(3) || body["reason"] != "hash mismatch" {
		t.Fatalf("broken verify body = %v", body)
	}
	if got := renderMetrics(); !strings.Contains(got, "fleet_audit_chain_ok 0") {
		t.Fatalf("metrics missing broken audit gauge: %s", got)
	}
}
