package testutil

import (
	"fmt"
	"sync"
)

// FakeID is a deterministic, monotonically increasing ID generator.
type FakeID struct {
	mu sync.Mutex
	n  int
}

// NewFakeID returns a generator starting at 1.
func NewFakeID() *FakeID { return &FakeID{} }

// New returns prefix plus a zero-padded counter, e.g. tsk_000001.
func (g *FakeID) New(prefix string) string {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.n++
	return fmt.Sprintf("%s%06d", prefix, g.n)
}
