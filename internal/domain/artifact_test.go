package domain

import (
	"strings"
	"testing"
)

func TestSanitizeArtifactsAllowListAndMarker(t *testing.T) {
	in := []ArtifactRef{
		{Kind: "file", URI: "file:///tmp/out.json", SHA256: "abc", Size: 3},
		{Kind: "url", URI: "https://example.com/report"},
		{Kind: "url", URI: "HTTP://Example.COM/upper"},
		{Kind: "evil", URI: "ftp://example.com/skip"},
		{Kind: "evil", URI: "javascript:alert(1)"},
		{Kind: "evil", URI: "data:text/plain,hi"},
		{Kind: "evil", URI: ""},
	}
	out := SanitizeArtifacts(in)
	if len(out) != 3 {
		t.Fatalf("kept %d, want 3: %+v", len(out), out)
	}
	if out[0].URI != "file:///tmp/out.json" || out[0].SHA256 != "abc" || out[0].Size != 3 {
		t.Fatalf("first = %+v", out[0])
	}
	if out[2].URI != "HTTP://Example.COM/upper" {
		t.Fatalf("scheme match must be case-insensitive: %+v", out[2])
	}
	for _, a := range out {
		if a.Metadata[ArtifactUnverifiedKey] != "true" {
			t.Fatalf("missing unverified marker: %+v", a)
		}
	}
	if SanitizeArtifacts(nil) != nil {
		t.Fatalf("nil input must stay nil")
	}
	if got := SanitizeArtifacts([]ArtifactRef{{URI: "ftp://x/y"}}); got != nil {
		t.Fatalf("all-filtered input = %+v, want nil", got)
	}
}

func TestSanitizeArtifactsDropsMalformedReferences(t *testing.T) {
	cases := []struct {
		name string
		ref  ArtifactRef
	}{
		{"leading space", ArtifactRef{URI: " file:///tmp/a"}},
		{"trailing space", ArtifactRef{URI: "file:///tmp/a "}},
		{"inner space", ArtifactRef{URI: "file:///tmp/a b"}},
		{"newline", ArtifactRef{URI: "file:///tmp/a\nb"}},
		{"tab", ArtifactRef{URI: "file:///tmp/a\tb"}},
		{"nul", ArtifactRef{URI: "file:///tmp/a\x00b"}},
		{"long uri", ArtifactRef{URI: "file:///tmp/" + strings.Repeat("a", MaxArtifactURILength)}},
		{"long kind", ArtifactRef{Kind: strings.Repeat("k", MaxArtifactKindLength+1), URI: "file:///tmp/a"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := SanitizeArtifacts([]ArtifactRef{tc.ref}); got != nil {
				t.Fatalf("malformed reference kept: %+v", got)
			}
		})
	}

	// Exactly at the URI limit is still accepted (the check is not off by one).
	atLimit := "file:///" + strings.Repeat("a", MaxArtifactURILength-len("file:///"))
	if len(atLimit) != MaxArtifactURILength {
		t.Fatalf("fixture length = %d", len(atLimit))
	}
	if got := SanitizeArtifacts([]ArtifactRef{{URI: atLimit}}); len(got) != 1 {
		t.Fatalf("uri at limit rejected: %+v", got)
	}
}

func TestSanitizeArtifactsDefaultsKindAndCapsCount(t *testing.T) {
	// An empty kind is normalised, not dropped: the store column is NOT NULL.
	got := SanitizeArtifacts([]ArtifactRef{{URI: "file:///tmp/no-kind"}})
	if len(got) != 1 || got[0].Kind != "file" {
		t.Fatalf("default kind = %+v", got)
	}

	// Duplicate URIs collapse onto the first declaration (store uniqueness).
	dup := SanitizeArtifacts([]ArtifactRef{
		{Kind: "file", URI: "file:///tmp/dup", Size: 1},
		{Kind: "url", URI: "file:///tmp/dup", Size: 2},
	})
	if len(dup) != 1 || dup[0].Size != 1 || dup[0].Kind != "file" {
		t.Fatalf("duplicate handling = %+v", dup)
	}

	// The per-attempt cap truncates in declaration order and never exceeds it.
	many := make([]ArtifactRef, 0, MaxArtifactsPerAttempt+10)
	for i := 0; i < MaxArtifactsPerAttempt+10; i++ {
		many = append(many, ArtifactRef{URI: "file:///tmp/cap-" + string(rune('a'+i%26)) + string(rune('a'+i/26))})
	}
	capped := SanitizeArtifacts(many)
	if len(capped) != MaxArtifactsPerAttempt {
		t.Fatalf("capped = %d, want %d", len(capped), MaxArtifactsPerAttempt)
	}
	if capped[0].URI != many[0].URI {
		t.Fatalf("cap must keep declaration order: first = %s", capped[0].URI)
	}
}

func TestSanitizeArtifactsDoesNotMutateInput(t *testing.T) {
	in := []ArtifactRef{{Kind: "file", URI: "file:///tmp/x", Metadata: map[string]string{"k": "v"}}}
	out := SanitizeArtifacts(in)
	if len(out) != 1 {
		t.Fatalf("out = %+v", out)
	}
	if _, ok := in[0].Metadata[ArtifactUnverifiedKey]; ok {
		t.Fatalf("input metadata mutated: %+v", in[0].Metadata)
	}
	if out[0].Metadata["k"] != "v" {
		t.Fatalf("caller metadata dropped: %+v", out[0].Metadata)
	}
	out[0].Metadata["k"] = "changed"
	if in[0].Metadata["k"] != "v" {
		t.Fatalf("output metadata aliases input: %+v", in[0].Metadata)
	}
}

func TestSanitizeArtifactsMetadataLimits(t *testing.T) {
	tooMany := map[string]string{}
	for i := 0; i <= MaxArtifactMetadataEntries; i++ {
		tooMany[string(rune('a'+i))] = "v"
	}
	if got := SanitizeArtifacts([]ArtifactRef{{URI: "file:///tmp/m", Metadata: tooMany}}); got != nil {
		t.Fatalf("oversized metadata kept: %+v", got)
	}
	long := map[string]string{"k": strings.Repeat("v", MaxArtifactMetadataValueLength+1)}
	if got := SanitizeArtifacts([]ArtifactRef{{URI: "file:///tmp/m", Metadata: long}}); got != nil {
		t.Fatalf("oversized metadata value kept: %+v", got)
	}
}

func TestNormalizeInputArtifactsAcceptsAndNormalizes(t *testing.T) {
	in := []ArtifactRef{
		{URI: "file:///tmp/input.json", Metadata: map[string]string{"role": "spec"}},
		{Kind: "url", URI: "HTTPS://example.com/spec", SHA256: "abc", Size: 4},
	}
	out, err := NormalizeInputArtifacts(in)
	if err != nil {
		t.Fatalf("NormalizeInputArtifacts: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("normalized = %+v", out)
	}
	if out[0].Kind != "file" || out[0].Metadata["role"] != "spec" {
		t.Fatalf("first normalized = %+v", out[0])
	}
	if out[1].Kind != "url" || out[1].URI != "HTTPS://example.com/spec" || out[1].SHA256 != "abc" || out[1].Size != 4 {
		t.Fatalf("second normalized = %+v", out[1])
	}
	out[0].Metadata["role"] = "changed"
	if in[0].Metadata["role"] != "spec" {
		t.Fatalf("normalized metadata aliases input: %+v", in[0].Metadata)
	}
	if got, err := NormalizeInputArtifacts(nil); err != nil || got != nil {
		t.Fatalf("nil input = (%+v, %v), want (nil, nil)", got, err)
	}
}

func TestNormalizeInputArtifactsRejectsInvalid(t *testing.T) {
	tooMany := make([]ArtifactRef, MaxArtifactsPerAttempt+1)
	for i := range tooMany {
		tooMany[i] = ArtifactRef{URI: "file:///tmp/" + string(rune('a'+i%26)) + string(rune('0'+i/26))}
	}
	cases := []struct {
		name string
		in   []ArtifactRef
	}{
		{"too many", tooMany},
		{"empty uri", []ArtifactRef{{Kind: "file"}}},
		{"bad scheme", []ArtifactRef{{URI: "ftp://example.com/x"}}},
		{"javascript scheme", []ArtifactRef{{URI: "javascript:alert(1)"}}},
		{"leading space", []ArtifactRef{{URI: " file:///tmp/a"}}},
		{"inner space", []ArtifactRef{{URI: "file:///tmp/a b"}}},
		{"control char", []ArtifactRef{{URI: "file:///tmp/a\nb"}}},
		{"invalid utf8", []ArtifactRef{{URI: "file:///tmp/\xff"}}},
		{"long uri", []ArtifactRef{{URI: "file:///" + strings.Repeat("a", MaxArtifactURILength)}}},
		{"long kind", []ArtifactRef{{Kind: strings.Repeat("k", MaxArtifactKindLength+1), URI: "file:///tmp/a"}}},
		{"duplicate uri", []ArtifactRef{{URI: "file:///tmp/dup"}, {URI: "file:///tmp/dup"}}},
		{"too many metadata", []ArtifactRef{{URI: "file:///tmp/m", Metadata: map[string]string{
			"a": "1", "b": "2", "c": "3", "d": "4", "e": "5", "f": "6", "g": "7", "h": "8",
			"i": "9", "j": "10", "k": "11", "l": "12", "m": "13", "n": "14", "o": "15", "p": "16", "q": "17",
		}}}},
		{"long metadata value", []ArtifactRef{{URI: "file:///tmp/m", Metadata: map[string]string{
			"k": strings.Repeat("v", MaxArtifactMetadataValueLength+1),
		}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if out, err := NormalizeInputArtifacts(tc.in); err == nil {
				t.Fatalf("accepted invalid inputs: %+v", out)
			}
		})
	}
}
