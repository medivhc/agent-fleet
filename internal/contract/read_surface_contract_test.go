package contract

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/api"
)

// TestHealthAndVersionSchemaAgreement pins the cross-layer read surface from
// §12.2/§12.7: both public endpoints report the same schema version as the
// store, reflect readiness state with 200/503, and never leak credentials,
// the database path or task contents.
func TestHealthAndVersionSchemaAgreement(t *testing.T) {
	const token = "health-secret-token"
	env := newContractEnv(t, token)
	ctx := context.Background()

	wantSchema, err := env.db.SchemaVersion(ctx)
	if err != nil {
		t.Fatalf("SchemaVersion: %v", err)
	}
	if wantSchema <= 0 {
		t.Fatalf("migrated schema version = %d, want positive", wantSchema)
	}

	versionRec := doReq(env.srv, http.MethodGet, "/v1/version", "", nil)
	if versionRec.Code != http.StatusOK {
		t.Fatalf("version status = %d body = %s", versionRec.Code, versionRec.Body.String())
	}
	var version struct {
		Version       string `json:"version"`
		Commit        string `json:"commit"`
		BuildDate     string `json:"build_date"`
		SchemaVersion int    `json:"schema_version"`
	}
	if err := json.Unmarshal(versionRec.Body.Bytes(), &version); err != nil {
		t.Fatalf("decode version: %v", err)
	}
	if version.Version != "1.0.0-test" || version.Commit != "abc123" ||
		version.BuildDate != "2026-12-20T00:00:00Z" || version.SchemaVersion != wantSchema {
		t.Fatalf("version response = %+v, want schema %d", version, wantSchema)
	}

	healthRec := doReq(env.srv, http.MethodGet, "/v1/healthz", "", nil)
	if healthRec.Code != http.StatusOK {
		t.Fatalf("healthz status = %d body = %s", healthRec.Code, healthRec.Body.String())
	}
	type healthBody struct {
		Status        string         `json:"status"`
		CoordinatorID string         `json:"coordinator_id"`
		Version       string         `json:"version"`
		SchemaVersion *int           `json:"schema_version"`
		Nodes         map[string]int `json:"nodes"`
		Queue         map[string]int `json:"queue"`
		Time          string         `json:"time"`
	}
	var health healthBody
	if err := json.Unmarshal(healthRec.Body.Bytes(), &health); err != nil {
		t.Fatalf("decode healthz: %v body=%s", err, healthRec.Body.String())
	}
	if health.Status != "ok" || health.CoordinatorID != "fleet-contract" || health.Version != "1.0.0-test" {
		t.Fatalf("health identity = %+v", health)
	}
	if health.SchemaVersion == nil || *health.SchemaVersion != wantSchema {
		t.Fatalf("health schema_version = %v, want %d", health.SchemaVersion, wantSchema)
	}
	if health.Queue["queued"] != 0 || health.Queue["running"] != 0 {
		t.Fatalf("empty queue = %+v", health.Queue)
	}
	if health.Nodes["healthy"] != 1 {
		t.Fatalf("node status counts = %+v, want healthy:1", health.Nodes)
	}
	if _, err := time.Parse(time.RFC3339Nano, health.Time); err != nil {
		t.Fatalf("healthz time = %q not RFC3339: %v", health.Time, err)
	}
	for name, raw := range map[string]string{
		"healthz": healthRec.Body.String(),
		"version": versionRec.Body.String(),
	} {
		for _, leak := range []string{token, env.dbPath} {
			if strings.Contains(raw, leak) {
				t.Fatalf("%s leaked %q: %s", name, leak, raw)
			}
		}
	}

	// Task content changes queue counters but must not appear in healthz.
	const secretGoal = "TOP-SECRET-GOAL-MARKER"
	createdRec := doReq(env.srv, http.MethodPost, "/v1/tasks", `{"goal":"`+secretGoal+`"}`, map[string]string{
		"Authorization": "Bearer " + token,
	})
	if createdRec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body = %s", createdRec.Code, createdRec.Body.String())
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(createdRec.Body.Bytes(), &created); err != nil || created.ID == "" {
		t.Fatalf("decode created task: %v body=%s", err, createdRec.Body.String())
	}

	// Sanity check: the marker really is task contents readable through the
	// authenticated detail endpoint, so its absence from healthz is meaningful.
	detail := doReq(env.srv, http.MethodGet, "/v1/tasks/"+created.ID, "", map[string]string{
		"Authorization": "Bearer " + token,
	})
	if detail.Code != http.StatusOK || !strings.Contains(detail.Body.String(), secretGoal) {
		t.Fatalf("task detail status=%d body=%s", detail.Code, detail.Body.String())
	}

	healthRec = doReq(env.srv, http.MethodGet, "/v1/healthz", "", nil)
	if err := json.Unmarshal(healthRec.Body.Bytes(), &health); err != nil {
		t.Fatal(err)
	}
	if health.Queue["queued"] != 1 || health.Queue["running"] != 0 {
		t.Fatalf("healthz queue after create = %+v, want queued=1 running=0", health.Queue)
	}
	if strings.Contains(healthRec.Body.String(), secretGoal) {
		t.Fatalf("healthz leaked task goal: %s", healthRec.Body.String())
	}

	// Readiness states keep the documented 503 + status vocabulary.
	for _, tc := range []struct {
		state  api.HealthState
		status string
	}{
		{api.HealthStarting, "starting"},
		{api.HealthDraining, "draining"},
	} {
		env.srv.SetHealthState(tc.state)
		rec := doReq(env.srv, http.MethodGet, "/v1/healthz", "", nil)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s healthz status = %d, want 503 body=%s", tc.status, rec.Code, rec.Body.String())
		}
		var body healthBody
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode %s healthz: %v", tc.status, err)
		}
		if body.Status != tc.status {
			t.Fatalf("healthz status field = %q, want %q", body.Status, tc.status)
		}
	}
}
