// Package clock provides the production wall clock used by the coordinator.
// Tests inject testutil.FakeClock instead.
package clock

import "time"

// System is the UTC wall clock with monotonic readings where available.
type System struct{}

// Now returns the current time in UTC.
func (System) Now() time.Time { return time.Now().UTC() }
