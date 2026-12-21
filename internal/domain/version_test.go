package domain

import "testing"

func TestNormalizeMinRuntimeVersion(t *testing.T) {
	valid := map[string]string{
		"":           "",
		"   ":        "",
		"0.7":        "0.7.0",
		"v0.7":       "0.7.0",
		"1":          "1.0.0",
		"1.2.3":      "1.2.3",
		" V2.10.4 ":  "2.10.4",
		"0.0.0":      "0.0.0",
		"10.20.3000": "10.20.3000",
	}
	for raw, want := range valid {
		got, err := NormalizeMinRuntimeVersion(raw)
		if err != nil {
			t.Fatalf("NormalizeMinRuntimeVersion(%q): unexpected error %v", raw, err)
		}
		if got != want {
			t.Fatalf("NormalizeMinRuntimeVersion(%q) = %q, want %q", raw, got, want)
		}
	}

	invalid := []string{
		"v", "dev", "fake", "1..2", ".1", "1.", "1.2.3.4",
		"-1", "1.-2", "1.2.x", "1.2-rc1", "1.2+build",
	}
	for _, raw := range invalid {
		if got, err := NormalizeMinRuntimeVersion(raw); err == nil {
			t.Fatalf("NormalizeMinRuntimeVersion(%q) = %q, want error", raw, got)
		}
	}
}

func TestRuntimeVersionAtLeast(t *testing.T) {
	cases := []struct {
		node string
		min  string
		want bool
	}{
		{"", "", true},
		{"fake", "", true},
		{"", "0.1", false},
		{"fake", "0.1", false},
		{"dev", "1.0.0", false},
		{"0.7.0", "0.7", true},
		{"0.7.0", "0.7.0", true},
		{"0.7.0", "0.7.1", false},
		{"0.6.9", "0.7", false},
		{"1.0.0", "0.9.9", true},
		{"1.2", "1.2.0", true},
		{"1.10.0", "1.9.9", true},
		{"v1.2.3", "1.2.0", true},
		{"V1.2.3", "v1.2.4", false},
		{"0.7.0-rc.1", "0.7.0", true},
		{"0.7.0+build.5", "0.7", true},
		{"agent-runtime/0.8.1", "0.8.0", true},
		{"agent-runtime/0.8.1", "0.9.0", false},
		{"1.2.3", "bogus", false},
	}
	for _, tc := range cases {
		if got := RuntimeVersionAtLeast(tc.node, tc.min); got != tc.want {
			t.Fatalf("RuntimeVersionAtLeast(%q, %q) = %v, want %v", tc.node, tc.min, got, tc.want)
		}
	}
}
