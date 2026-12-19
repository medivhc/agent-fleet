package domain

import (
	"strconv"
	"strings"
)

// IsInfraFailureCode reports whether an attempt error code denotes a node or
// transport infrastructure failure (§8.6/§9.4). Only retryable failures with
// such a code consume the task's independent infra_failures budget.
func IsInfraFailureCode(code string) bool {
	c := strings.ToLower(strings.TrimSpace(code))
	switch c {
	case "node_unreachable", "node_not_found", "unavailable", "internal_error",
		"runtime_client_error", "create_session_failed", "rate_limited",
		"client_quota_exceeded", "queue_full", "server_error",
		"service_unavailable", "bad_gateway", "gateway_timeout",
		"connection_refused", "connection_reset", "dns_error":
		return true
	case "http_429":
		return true
	}
	if strings.HasPrefix(c, "http_5") {
		n, err := strconv.Atoi(strings.TrimPrefix(c, "http_"))
		return err == nil && n >= 500 && n < 600
	}
	return false
}
