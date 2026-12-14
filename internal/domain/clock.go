package domain

import "time"

// IDGenerator is deliberately injectable: tests use a deterministic counter,
// production uses crypto/rand with the prefixes in ids.go.
type IDGenerator interface {
	New(prefix string) string
}

// Clock is injected anywhere time matters. Production uses UTC wall clock;
// tests use testutil.FakeClock and never sleep.
type Clock interface {
	Now() time.Time
}

// Rand is the full-jitter source used by the retry policy (§9.4). Tests inject
// a deterministic implementation; production wraps math/rand/v2 or crypto/rand.
type Rand interface {
	Float64() float64
}
