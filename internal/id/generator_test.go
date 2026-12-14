package id

import (
	"strings"
	"testing"
)

func TestGeneratorPrefixAndLength(t *testing.T) {
	g := New()
	got := g.New("tsk_")
	if !strings.HasPrefix(got, "tsk_") {
		t.Fatalf("id %q missing prefix", got)
	}
	if len(got) != len("tsk_")+32 {
		t.Fatalf("id %q length = %d, want %d", got, len(got), len("tsk_")+32)
	}
}

func TestGeneratorUnique(t *testing.T) {
	g := New()
	seen := make(map[string]bool, 1000)
	for i := 0; i < 1000; i++ {
		id := g.New("att_")
		if seen[id] {
			t.Fatalf("duplicate id %q", id)
		}
		seen[id] = true
	}
}
