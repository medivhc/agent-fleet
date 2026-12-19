package domain

import "testing"

func TestIsNodeDispatchFailureCode(t *testing.T) {
	for _, code := range []string{
		"node_unreachable", "node_not_found", "unavailable", "internal_error",
		"runtime_client_error", "create_session_failed", "http_503", "task_timeout", "timeout",
	} {
		if !IsNodeDispatchFailureCode(code) {
			t.Errorf("IsNodeDispatchFailureCode(%q) = false, want true", code)
		}
	}
	for _, code := range []string{
		"provider_overloaded", "tool_error", "result_invalid", "session_not_found",
		"node_auth", "task_failed", "invalid_request", "",
	} {
		if IsNodeDispatchFailureCode(code) {
			t.Errorf("IsNodeDispatchFailureCode(%q) = true, want false", code)
		}
	}
	if !IsNodeAuthFailureCode("NODE_AUTH") || IsNodeAuthFailureCode("auth_invalid") {
		t.Fatal("node auth classification mismatch")
	}
}
