package domain

import "testing"

func TestIsInfraFailureCode(t *testing.T) {
	for _, code := range []string{
		"node_unreachable", "NODE_NOT_FOUND", "unavailable", "internal_error",
		"runtime_client_error", "create_session_failed", "rate_limited",
		"client_quota_exceeded", "queue_full", "http_503", "http_429",
		"bad_gateway", "connection_refused",
	} {
		if !IsInfraFailureCode(code) {
			t.Errorf("IsInfraFailureCode(%q) = false, want true", code)
		}
	}
	for _, code := range []string{
		"provider_overloaded", "tool_error", "result_invalid", "task_timeout",
		"session_not_found", "node_auth", "http_400", "http_404", "unknown_error", "",
	} {
		if IsInfraFailureCode(code) {
			t.Errorf("IsInfraFailureCode(%q) = true, want false", code)
		}
	}
}
