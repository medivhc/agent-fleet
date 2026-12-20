package contract

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
)

const maxContractBody = 1 << 20 // §12.1 request body cap

// TestOversizedBodiesMapTo413AcrossWriteEndpoints pins the shared 1 MiB body
// contract from §12.1 on every endpoint that accepts a request body. All of
// them must answer the same 413 payload_too_large envelope no matter how far
// the body exceeds the cap (http.MaxBytesReader used to fail early with 400 on
// larger bodies, which is the inconsistency this contract prevents).
func TestOversizedBodiesMapTo413AcrossWriteEndpoints(t *testing.T) {
	env := newContractEnv(t, "")
	endpoints := []struct {
		name string
		path string
	}{
		{"create task", "/v1/tasks"},
		{"attempt result", "/v1/tasks/tsk_x/attempts/att_x/result"},
		{"handoff", "/v1/tasks/tsk_x/handoff"},
		{"drain", "/v1/nodes/node-a/drain"},
	}

	for _, ep := range endpoints {
		t.Run(ep.name, func(t *testing.T) {
			// At the cap the body still reaches the decoder (or the empty
			// body path for drain); it must not be rejected as 413.
			atCap := doReq(env.srv, http.MethodPost, ep.path, strings.Repeat(" ", maxContractBody), nil)
			if atCap.Code == http.StatusRequestEntityTooLarge {
				t.Fatalf("body at 1 MiB rejected as 413: %s", atCap.Body.String())
			}
			if ep.name == "drain" {
				if atCap.Code != http.StatusAccepted {
					t.Fatalf("whitespace drain body status = %d body = %s", atCap.Code, atCap.Body.String())
				}
			} else {
				requireErrorEnvelope(t, atCap, http.StatusBadRequest, "invalid_request")
			}

			for _, size := range []int{maxContractBody + 1, maxContractBody + 4096} {
				rec := doReq(env.srv, http.MethodPost, ep.path, strings.Repeat(" ", size), nil)
				envl := requireErrorEnvelope(t, rec, http.StatusRequestEntityTooLarge, "payload_too_large")
				if *envl.Error.Retryable {
					t.Fatalf("size %d retryable = true, want false", size)
				}
			}
		})
	}
}

// TestGoalAcceptanceLimitBoundary covers the separate 256 KiB goal+acceptance
// cap in §12.1, including the exact boundary and the combined-length rule.
func TestGoalAcceptanceLimitBoundary(t *testing.T) {
	env := newContractEnv(t, "")
	const maxGoal = 256 << 10

	body := func(goalBytes, acceptanceBytes int) string {
		return fmt.Sprintf(`{"goal":%q,"acceptance":%q}`,
			strings.Repeat("g", goalBytes), strings.Repeat("a", acceptanceBytes))
	}

	// Exactly 256 KiB combined is allowed.
	exact := doReq(env.srv, http.MethodPost, "/v1/tasks", body(maxGoal, 0), nil)
	if exact.Code != http.StatusCreated {
		t.Fatalf("goal at 256 KiB status = %d body = %s", exact.Code, exact.Body.String())
	}
	exactCombined := doReq(env.srv, http.MethodPost, "/v1/tasks", body(200_000, maxGoal-200_000), nil)
	if exactCombined.Code != http.StatusCreated {
		t.Fatalf("combined at 256 KiB status = %d body = %s", exactCombined.Code, exactCombined.Body.String())
	}

	for name, payload := range map[string]string{
		"goal one byte over":       body(maxGoal+1, 0),
		"combined one byte over":   body(200_000, maxGoal-200_000+1),
		"acceptance alone over":    `{"goal":"ok","acceptance":` + fmt.Sprintf("%q", strings.Repeat("a", maxGoal)) + `}`,
		"goal and acceptance over": body(maxGoal, 1),
	} {
		t.Run(name, func(t *testing.T) {
			rec := doReq(env.srv, http.MethodPost, "/v1/tasks", payload, nil)
			envl := requireErrorEnvelope(t, rec, http.StatusRequestEntityTooLarge, "payload_too_large")
			if *envl.Error.Retryable {
				t.Fatalf("retryable = true, want false")
			}
		})
	}
}

// TestStrictDecodingAcrossWriteEndpoints checks that every body-bearing
// endpoint applies the same strict single-object JSON decoding: unknown
// fields, wrong JSON types, malformed JSON and trailing JSON are all
// 400 invalid_request rather than being silently ignored.
func TestStrictDecodingAcrossWriteEndpoints(t *testing.T) {
	env := newContractEnv(t, "")
	suites := []struct {
		name  string
		path  string
		cases map[string]string
	}{
		{
			name: "create task",
			path: "/v1/tasks",
			cases: map[string]string{
				"unknown field": `{"goal":"ok","oops":true}`,
				"wrong type":    `{"goal":"ok","priority":"high"}`,
				"trailing json": `{"goal":"ok"}{"goal":"again"}`,
				"malformed":     `{`,
				"array body":    `[]`,
			},
		},
		{
			name: "attempt result",
			path: "/v1/tasks/tsk_x/attempts/att_x/result",
			cases: map[string]string{
				"unknown field": `{"status":"succeeded","oops":true}`,
				"wrong type":    `{"status":1}`,
				"trailing json": `{"status":"succeeded"}{}`,
				"malformed":     `{`,
				"array body":    `[]`,
			},
		},
		{
			name: "handoff",
			path: "/v1/tasks/tsk_x/handoff",
			cases: map[string]string{
				"unknown field": `{"to_node":"node-a","oops":true}`,
				"wrong type":    `{"to_node":123}`,
				"trailing json": `{"to_node":"node-a"}{}`,
				"malformed":     `{`,
				"array body":    `[]`,
			},
		},
		{
			name: "drain",
			path: "/v1/nodes/node-a/drain",
			cases: map[string]string{
				"unknown field": `{"cancel_running":true,"oops":true}`,
				"wrong type":    `{"cancel_running":"yes"}`,
				"trailing json": `{"cancel_running":true}{}`,
				"malformed":     `{`,
				"array body":    `[]`,
			},
		},
	}

	for _, suite := range suites {
		t.Run(suite.name, func(t *testing.T) {
			for name, payload := range suite.cases {
				t.Run(name, func(t *testing.T) {
					rec := doReq(env.srv, http.MethodPost, suite.path, payload, nil)
					envl := requireErrorEnvelope(t, rec, http.StatusBadRequest, "invalid_request")
					if *envl.Error.Retryable {
						t.Fatalf("retryable = true, want false")
					}
				})
			}
		})
	}
}
