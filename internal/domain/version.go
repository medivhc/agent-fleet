package domain

import (
	"fmt"
	"strconv"
	"strings"
)

// runtimeVersion is the numeric major.minor.patch core used for the
// min_runtime_version hard filter (§7.2 #5).
type runtimeVersion struct {
	major int
	minor int
	patch int
}

func (v runtimeVersion) String() string {
	return fmt.Sprintf("%d.%d.%d", v.major, v.minor, v.patch)
}

// parseRuntimeVersion parses 1-3 dot-separated non-negative numeric parts. It
// is deliberately small and dependency-free: the fleet contract only needs to
// order runtime release versions, not implement the full semver grammar.
func parseRuntimeVersion(raw string) (runtimeVersion, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return runtimeVersion{}, false
	}
	if strings.HasPrefix(s, "v") || strings.HasPrefix(s, "V") {
		s = s[1:]
	}
	parts := strings.Split(s, ".")
	if len(parts) < 1 || len(parts) > 3 {
		return runtimeVersion{}, false
	}
	nums := [3]int{}
	for i, part := range parts {
		if part == "" {
			return runtimeVersion{}, false
		}
		for _, r := range part {
			if r < '0' || r > '9' {
				return runtimeVersion{}, false
			}
		}
		n, err := strconv.Atoi(part)
		if err != nil || n < 0 {
			return runtimeVersion{}, false
		}
		nums[i] = n
	}
	return runtimeVersion{major: nums[0], minor: nums[1], patch: nums[2]}, true
}

// parseNodeRuntimeVersion accepts the version string recorded from a node's
// GET /v1/version (§8.1). Real deployments may report a leading "v", a
// "name/major.minor.patch" prefix, or "-rc"/"+build" suffixes; those wrappers
// are ignored for the numeric ordering and the core must still be numeric.
func parseNodeRuntimeVersion(raw string) (runtimeVersion, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return runtimeVersion{}, false
	}
	if i := strings.LastIndex(s, "/"); i >= 0 {
		s = s[i+1:]
	}
	if i := strings.IndexAny(s, "-+"); i >= 0 {
		s = s[:i]
	}
	return parseRuntimeVersion(s)
}

// NormalizeMinRuntimeVersion validates and canonicalizes a task's optional
// min_runtime_version. An empty string means no constraint. Non-empty input
// must be 1-3 numeric components with an optional leading "v" (for example
// "0.7", "v0.7.0"); the result is always canonical "major.minor.patch".
func NormalizeMinRuntimeVersion(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", nil
	}
	v, ok := parseRuntimeVersion(raw)
	if !ok {
		return "", fmt.Errorf("min_runtime_version must be 1-3 numeric components like 0.7 or 1.2.3")
	}
	return v.String(), nil
}

// RuntimeVersionAtLeast reports whether nodeVersion satisfies the task's
// min_runtime_version floor (§7.2 #5). An empty floor always matches, even
// when the node has no reported version. When a floor is set, an empty or
// unparseable node version does not satisfy it.
func RuntimeVersionAtLeast(nodeVersion, minRuntimeVersion string) bool {
	minRaw := strings.TrimSpace(minRuntimeVersion)
	if minRaw == "" {
		return true
	}
	min, ok := parseRuntimeVersion(minRaw)
	if !ok {
		return false
	}
	got, ok := parseNodeRuntimeVersion(nodeVersion)
	if !ok {
		return false
	}
	if got.major != min.major {
		return got.major > min.major
	}
	if got.minor != min.minor {
		return got.minor > min.minor
	}
	return got.patch >= min.patch
}
