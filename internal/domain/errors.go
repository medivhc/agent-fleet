package domain

import "errors"

// Shared sentinel errors. Store errors wrap these so callers can use errors.Is
// without depending on the SQLite driver.
var (
	ErrNotFound            = errors.New("domain: not found")
	ErrConflict            = errors.New("domain: conflict")
	ErrIdempotencyConflict = errors.New("domain: idempotency key reused with a different request")
	ErrInvalidTransition   = errors.New("domain: illegal state transition")
	ErrLeaseLost           = errors.New("domain: lease lost")
	ErrQueueFull           = errors.New("domain: queue full")
	ErrNoCandidate         = errors.New("domain: no eligible node")
	ErrNotImplemented      = errors.New("domain: not implemented (W-02 skeleton)")
)
