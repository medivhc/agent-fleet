package testutil

import (
	"testing"
	"time"
)

// Eventually polls fn until it returns true or timeout expires. Use it instead
// of fixed sleeps; 5ms is the minimum poll interval on all supported platforms.
func Eventually(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within %s", timeout)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
