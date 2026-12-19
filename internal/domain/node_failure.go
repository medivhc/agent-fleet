package domain

import "strings"

// IsNodeAuthFailureCode reports whether a dispatch error means the node
// rejected the coordinator's credentials (§7.7/§8.6) and must be quarantined
// immediately.
func IsNodeAuthFailureCode(code string) bool {
	return strings.EqualFold(strings.TrimSpace(code), "node_auth")
}

// IsNodeDispatchFailureCode reports whether a failed attempt counts toward a
// node's dispatch circuit breaker (§7.7): connection/DNS/5xx/timeouts and
// transport-style infrastructure errors. Business/provider failures (for
// example provider_overloaded or result_invalid) and session-level errors
// (session_not_found) do not count against the node.
func IsNodeDispatchFailureCode(code string) bool {
	c := strings.ToLower(strings.TrimSpace(code))
	if c == "task_timeout" || c == "timeout" {
		return true
	}
	return IsInfraFailureCode(c)
}
