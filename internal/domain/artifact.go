package domain

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// Artifact declaration limits from §9.2. They are deliberately small: an
// attempt normally declares a handful of references, and the whole result
// report is already capped at 1 MiB by the API. Bounding each field keeps a
// hostile or buggy agent from turning the artifacts table into a dump.
const (
	// MaxArtifactsPerAttempt caps how many references one attempt may record.
	MaxArtifactsPerAttempt = 64
	// MaxArtifactURILength caps a single URI.
	MaxArtifactURILength = 2048
	// MaxArtifactKindLength caps the free-form kind label.
	MaxArtifactKindLength = 32
	// MaxArtifactMetadataEntries caps metadata keys per reference.
	MaxArtifactMetadataEntries = 16
	// MaxArtifactMetadataValueLength caps one metadata value.
	MaxArtifactMetadataValueLength = 256
	// ArtifactUnverifiedKey is the metadata marker §9.2 requires on every
	// recorded reference: fleet never fetches or validates the target.
	ArtifactUnverifiedKey = "unverified"
)

// ArtifactURIAllowed reports whether uri is on the §9.2 allow-list: http(s)
// and file only. The scheme check is case-insensitive because URI schemes are.
// Fleet never dereferences the URI, so this is a filtering rule, not a
// security boundary for content.
func ArtifactURIAllowed(uri string) bool {
	lower := strings.ToLower(uri)
	return strings.HasPrefix(lower, "http://") ||
		strings.HasPrefix(lower, "https://") ||
		strings.HasPrefix(lower, "file://")
}

// SanitizeArtifacts applies the §9.2 allow-list and size limits to declared
// artifact references. It is the single contract shared by the results service
// and the platoon adapter, so both write paths accept exactly the same
// references:
//
//   - the URI must be http(s):// or file:// (nothing else is recorded);
//   - empty URIs and URIs with leading/trailing or embedded whitespace/control
//     characters are dropped (they cannot be a valid reference);
//   - URIs longer than MaxArtifactURILength, kinds longer than
//     MaxArtifactKindLength, more than MaxArtifactMetadataEntries metadata keys
//     or oversized metadata values are dropped as a whole (never truncated:
//     a truncated URI would point somewhere else);
//   - an empty kind defaults to "file";
//   - duplicate URIs collapse onto the first declaration, matching the
//     (attempt_id, uri) uniqueness the store enforces;
//   - at most MaxArtifactsPerAttempt references survive, in declaration order;
//   - every surviving reference carries metadata["unverified"]="true".
//
// The result is nil when nothing survives, so an empty declaration stays
// empty rather than becoming an empty slice in JSON.
func SanitizeArtifacts(in []ArtifactRef) []ArtifactRef {
	if len(in) == 0 {
		return nil
	}
	out := make([]ArtifactRef, 0, len(in))
	seen := make(map[string]bool, len(in))
	for _, a := range in {
		if len(out) >= MaxArtifactsPerAttempt {
			break
		}
		if !ArtifactURIAllowed(a.URI) {
			continue
		}
		if a.URI != strings.TrimSpace(a.URI) || !utf8.ValidString(a.URI) ||
			strings.ContainsFunc(a.URI, isArtifactURIForbiddenRune) {
			continue
		}
		if len(a.URI) > MaxArtifactURILength {
			continue
		}
		if a.Kind == "" {
			a.Kind = "file"
		}
		if len(a.Kind) > MaxArtifactKindLength || !utf8.ValidString(a.Kind) {
			continue
		}
		if len(a.Metadata) > MaxArtifactMetadataEntries {
			continue
		}
		tooBig := false
		for k, v := range a.Metadata {
			if len(k) > MaxArtifactMetadataValueLength || len(v) > MaxArtifactMetadataValueLength {
				tooBig = true
				break
			}
		}
		if tooBig {
			continue
		}
		if seen[a.URI] {
			continue
		}
		seen[a.URI] = true

		metadata := make(map[string]string, len(a.Metadata)+1)
		for k, v := range a.Metadata {
			metadata[k] = v
		}
		metadata[ArtifactUnverifiedKey] = "true"
		a.Metadata = metadata
		out = append(out, a)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// NormalizeInputArtifacts validates caller-supplied task inputs (§4.4/§8.3).
// Result artifacts are best-effort filtered by SanitizeArtifacts because they
// come from an untrusted model reply; task inputs are part of the caller's
// request, so an invalid reference is rejected with an error instead of being
// silently dropped. Accepted references are normalized (empty kind becomes
// "file"), deduplicated by URI rejection and shallow-copied so the stored task
// cannot alias the request decoder's maps.
func NormalizeInputArtifacts(in []ArtifactRef) ([]ArtifactRef, error) {
	if len(in) == 0 {
		return nil, nil
	}
	if len(in) > MaxArtifactsPerAttempt {
		return nil, fmt.Errorf("inputs: at most %d references are allowed, got %d", MaxArtifactsPerAttempt, len(in))
	}
	out := make([]ArtifactRef, 0, len(in))
	seen := make(map[string]bool, len(in))
	for i, a := range in {
		if !ArtifactURIAllowed(a.URI) {
			return nil, fmt.Errorf("inputs[%d].uri: must use http://, https:// or file://", i)
		}
		if a.URI != strings.TrimSpace(a.URI) || !utf8.ValidString(a.URI) ||
			strings.ContainsFunc(a.URI, isArtifactURIForbiddenRune) {
			return nil, fmt.Errorf("inputs[%d].uri: must not contain whitespace or control characters", i)
		}
		if len(a.URI) > MaxArtifactURILength {
			return nil, fmt.Errorf("inputs[%d].uri: exceeds %d bytes", i, MaxArtifactURILength)
		}
		if a.Kind == "" {
			a.Kind = "file"
		}
		if len(a.Kind) > MaxArtifactKindLength || !utf8.ValidString(a.Kind) {
			return nil, fmt.Errorf("inputs[%d].kind: exceeds %d bytes or is invalid UTF-8", i, MaxArtifactKindLength)
		}
		if len(a.Metadata) > MaxArtifactMetadataEntries {
			return nil, fmt.Errorf("inputs[%d].metadata: at most %d entries are allowed", i, MaxArtifactMetadataEntries)
		}
		metadata := make(map[string]string, len(a.Metadata))
		for k, v := range a.Metadata {
			if len(k) > MaxArtifactMetadataValueLength || len(v) > MaxArtifactMetadataValueLength {
				return nil, fmt.Errorf("inputs[%d].metadata: key and value must be <= %d bytes", i, MaxArtifactMetadataValueLength)
			}
			metadata[k] = v
		}
		if len(metadata) > 0 {
			a.Metadata = metadata
		} else {
			a.Metadata = nil
		}
		if seen[a.URI] {
			return nil, fmt.Errorf("inputs[%d].uri: duplicate reference %q", i, a.URI)
		}
		seen[a.URI] = true
		out = append(out, a)
	}
	return out, nil
}

// isArtifactURIForbiddenRune rejects control characters and whitespace inside
// a URI. A space in a reference is a sign the agent pasted prose or a shell
// snippet instead of a URI, and it would make the stored value unusable.
func isArtifactURIForbiddenRune(r rune) bool {
	return r < 0x20 || r == 0x7f || r == ' '
}
