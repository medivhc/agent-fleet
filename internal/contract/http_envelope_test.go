package contract

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/medivhc/agent-fleet/internal/api"
)

// TestPublicEndpointsBypassAndEnforceBearerAuth walks every registered route
// with auth enabled. §12.1 makes only GET /v1/healthz and GET /v1/version
// public; every other route, including the catch-all, must reject missing or
// wrong credentials before running its handler.
func TestPublicEndpointsBypassAndEnforceBearerAuth(t *testing.T) {
	const token = "contract-secret-token"
	env := newContractEnv(t, token)

	for _, path := range []string{"/v1/healthz", "/v1/version"} {
		rec := doReq(env.srv, http.MethodGet, path, "", map[string]string{
			"X-Request-ID": "req-public",
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("public %s status = %d body = %s", path, rec.Code, rec.Body.String())
		}
		if !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") {
			t.Fatalf("public %s Content-Type = %q", path, rec.Header().Get("Content-Type"))
		}
		if got := rec.Header().Get("X-Request-ID"); got != "req-public" {
			t.Fatalf("public %s X-Request-ID = %q", path, got)
		}
	}

	protected := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/v1/nodes"},
		{http.MethodPost, "/v1/nodes/node-a/drain"},
		{http.MethodPost, "/v1/nodes/node-a/resume"},
		{http.MethodPost, "/v1/tasks"},
		{http.MethodGet, "/v1/tasks"},
		{http.MethodGet, "/v1/tasks/tsk_missing"},
		{http.MethodGet, "/v1/tasks/tsk_missing/platoon"},
		{http.MethodGet, "/v1/tasks/tsk_missing/attempts"},
		{http.MethodGet, "/v1/tasks/tsk_missing/events"},
		{http.MethodGet, "/v1/tasks/tsk_missing/migrations"},
		{http.MethodGet, "/v1/tasks/tsk_missing/artifacts"},
		{http.MethodPost, "/v1/tasks/tsk_missing/cancel"},
		{http.MethodPost, "/v1/tasks/tsk_missing/retry"},
		{http.MethodPost, "/v1/tasks/tsk_missing/attempts/att_missing/result"},
		{http.MethodPost, "/v1/tasks/tsk_missing/handoff"},
		{http.MethodGet, "/v1/audit/verify"},
		{http.MethodGet, "/v1/audit/events"},
		{http.MethodGet, "/v1/metrics"},
	}
	for _, tc := range protected {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			rec := doReq(env.srv, tc.method, tc.path, "", nil)
			envl := requireErrorEnvelope(t, rec, http.StatusUnauthorized, "unauthorized")
			if *envl.Error.Retryable {
				t.Fatalf("unauthorized retryable = true")
			}
			if got := rec.Header().Get("WWW-Authenticate"); !strings.HasPrefix(got, "Bearer") {
				t.Fatalf("WWW-Authenticate = %q, want Bearer challenge", got)
			}

			// A valid bearer token (case-insensitive scheme, per RFC 7235)
			// must pass auth; the downstream status depends on the fixture
			// data and is checked elsewhere. Only 401 here means auth failed.
			ok := doReq(env.srv, tc.method, tc.path, "", map[string]string{
				"Authorization": "bearer " + token,
			})
			if ok.Code == http.StatusUnauthorized {
				t.Fatalf("valid token rejected: %s", ok.Body.String())
			}
		})
	}

	for _, auth := range []string{"", "Bearer wrong", "Basic " + token, "Bearer a b"} {
		rec := doReq(env.srv, http.MethodGet, "/v1/nodes", "", map[string]string{"Authorization": auth})
		requireErrorEnvelope(t, rec, http.StatusUnauthorized, "unauthorized")
	}
}

func TestCatchAllUnknownV1RoutesStayBehindAuthAndReturn501(t *testing.T) {
	const token = "contract-secret-token"
	env := newContractEnv(t, token)

	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/v1/nope"},
		{http.MethodGet, "/v1/tasks/tsk_x/unknown"},
		{http.MethodPatch, "/v1/tasks"},
		{http.MethodDelete, "/v1/tasks/tsk_x"},
		{http.MethodPut, "/v1/nodes/node-a"},
	} {
		noAuth := doReq(env.srv, tc.method, tc.path, "", nil)
		requireErrorEnvelope(t, noAuth, http.StatusUnauthorized, "unauthorized")

		rec := doReq(env.srv, tc.method, tc.path, "", map[string]string{
			"Authorization": "Bearer " + token,
			"X-Request-ID":  "req-unknown",
		})
		envl := requireErrorEnvelope(t, rec, http.StatusNotImplemented, "not_implemented")
		if *envl.Error.Retryable {
			t.Fatalf("%s %s retryable = true, want false", tc.method, tc.path)
		}
		if got := rec.Header().Get("X-Request-ID"); got != "req-unknown" {
			t.Fatalf("%s %s X-Request-ID = %q", tc.method, tc.path, got)
		}
	}
}

func TestRequestIDPresentOnSuccessAndFailure(t *testing.T) {
	env := newContractEnv(t, "secret")

	echo := doReq(env.srv, http.MethodGet, "/v1/version", "", map[string]string{
		"X-Request-ID": "  req-trimmed  ",
	})
	if echo.Code != http.StatusOK {
		t.Fatalf("version status = %d", echo.Code)
	}
	if got := echo.Header().Get("X-Request-ID"); got != "req-trimmed" {
		t.Fatalf("X-Request-ID = %q, want trimmed echo", got)
	}

	first := doReq(env.srv, http.MethodGet, "/v1/version", "", nil)
	second := doReq(env.srv, http.MethodGet, "/v1/nodes", "", nil)
	id1, id2 := first.Header().Get("X-Request-ID"), second.Header().Get("X-Request-ID")
	if id1 == "" || id2 == "" {
		t.Fatalf("generated request ids: %q, %q", id1, id2)
	}
	if id1 == id2 {
		t.Fatalf("generated request ids collided: %q", id1)
	}

	// Error paths keep the same request-id correlation: 400, 404 and 501.
	for _, tc := range []struct {
		method string
		path   string
		body   string
		status int
		code   string
	}{
		{http.MethodPost, "/v1/tasks", `{}`, http.StatusBadRequest, "invalid_request"},
		{http.MethodGet, "/v1/tasks/tsk_missing", "", http.StatusNotFound, "task_not_found"},
		{http.MethodPost, "/v1/nope", "", http.StatusNotImplemented, "not_implemented"},
	} {
		rec := doReq(env.srv, tc.method, tc.path, tc.body, map[string]string{
			"Authorization": "Bearer secret",
			"X-Request-ID":  "req-error-path",
		})
		requireErrorEnvelope(t, rec, tc.status, tc.code)
		if got := rec.Header().Get("X-Request-ID"); got != "req-error-path" {
			t.Fatalf("%s %s X-Request-ID = %q", tc.method, tc.path, got)
		}
	}
}

// TestErrorEnvelopeAcrossStatusCodes pins the single error body shape and
// retryability convention across representative control-plane failures.
func TestErrorEnvelopeAcrossStatusCodes(t *testing.T) {
	const token = "secret"
	env := newContractEnv(t, token)
	auth := map[string]string{"Authorization": "Bearer " + token}

	first := doReq(env.srv, http.MethodPost, "/v1/tasks", `{"goal":"idempotent"}`, map[string]string{
		"Authorization":   "Bearer " + token,
		"Idempotency-Key": "conflict-key",
	})
	if first.Code != http.StatusCreated {
		t.Fatalf("seed create status = %d body = %s", first.Code, first.Body.String())
	}

	noRegistry := api.New(api.Deps{AuthToken: token})
	cases := []struct {
		name      string
		srv       *api.Server
		method    string
		path      string
		body      string
		headers   map[string]string
		status    int
		code      string
		retryable bool
	}{
		{
			name: "unauthorized", srv: env.srv, method: http.MethodGet, path: "/v1/tasks",
			status: http.StatusUnauthorized, code: "unauthorized", retryable: false,
		},
		{
			name: "invalid_request", srv: env.srv, method: http.MethodPost, path: "/v1/tasks",
			body: `{"goal":""}`, headers: auth,
			status: http.StatusBadRequest, code: "invalid_request", retryable: false,
		},
		{
			name: "task_not_found", srv: env.srv, method: http.MethodGet, path: "/v1/tasks/tsk_missing",
			headers: auth, status: http.StatusNotFound, code: "task_not_found", retryable: false,
		},
		{
			name: "idempotency_conflict", srv: env.srv, method: http.MethodPost, path: "/v1/tasks",
			body: `{"goal":"different body"}`, headers: map[string]string{
				"Authorization": "Bearer " + token, "Idempotency-Key": "conflict-key",
			},
			status: http.StatusConflict, code: "idempotency_conflict", retryable: false,
		},
		{
			name: "payload_too_large", srv: env.srv, method: http.MethodPost, path: "/v1/tasks",
			body: strings.Repeat(" ", 1<<20+1), headers: auth,
			status: http.StatusRequestEntityTooLarge, code: "payload_too_large", retryable: false,
		},
		{
			name: "not_implemented", srv: env.srv, method: http.MethodPost, path: "/v1/nope",
			headers: auth, status: http.StatusNotImplemented, code: "not_implemented", retryable: false,
		},
		{
			name: "service_unavailable", srv: noRegistry, method: http.MethodGet, path: "/v1/nodes",
			headers: auth, status: http.StatusServiceUnavailable, code: "registry_unavailable", retryable: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doReq(tc.srv, tc.method, tc.path, tc.body, tc.headers)
			envl := requireErrorEnvelope(t, rec, tc.status, tc.code)
			if *envl.Error.Retryable != tc.retryable {
				t.Fatalf("retryable = %v, want %v", *envl.Error.Retryable, tc.retryable)
			}
		})
	}
}

// TestJSONContentTypeConsistent checks that JSON success and error responses
// share one content type and that list responses are decoded JSON objects.
func TestJSONContentTypeConsistent(t *testing.T) {
	const token = "secret"
	env := newContractEnv(t, token)
	auth := map[string]string{"Authorization": "Bearer " + token}

	ok := doReq(env.srv, http.MethodGet, "/v1/tasks", "", auth)
	if ok.Code != http.StatusOK {
		t.Fatalf("list status = %d body = %s", ok.Code, ok.Body.String())
	}
	createdType := ok.Header().Get("Content-Type")
	if createdType == "" {
		t.Fatal("Content-Type missing on JSON success")
	}
	bad := doReq(env.srv, http.MethodPost, "/v1/tasks", `{`, auth)
	requireErrorEnvelope(t, bad, http.StatusBadRequest, "invalid_request")
	if got := bad.Header().Get("Content-Type"); got != createdType {
		t.Fatalf("error Content-Type = %q, success Content-Type = %q", got, createdType)
	}
	var parsed map[string]json.RawMessage
	if err := json.Unmarshal(ok.Body.Bytes(), &parsed); err != nil {
		t.Fatalf("success body is not JSON: %v", err)
	}
	if _, present := parsed["tasks"]; !present {
		t.Fatalf("list body = %s", ok.Body.String())
	}
}
