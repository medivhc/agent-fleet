// Package domain holds pure domain types for agent-fleet: identifiers, node /
// task / attempt state, results and task events. It must stay dependency-free
// (stdlib only) so routing, aggregation and the API can share it without
// pulling in storage or transport.
package domain

// NodeID identifies a registered agent-runtime node (nod_...).
type NodeID string

// TaskID identifies a task (tsk_...).
type TaskID string

// AttemptID identifies one dispatch attempt of a task (att_...).
type AttemptID string

// MigrationID identifies a logical or physical session migration (mig_...).
type MigrationID string

// EventID is a per-task monotonic sequence (starts at 1, doubles as SSE
// Last-Event-ID).
type EventID int64

// Prefixes are the stable prefixes used by the production ID generator.
const (
	PrefixNode      = "nod_"
	PrefixTask      = "tsk_"
	PrefixAttempt   = "att_"
	PrefixMigrate   = "mig_"
	PrefixArtifact  = "art_"
	PrefixEvent     = "evt_"
	PrefixRequestID = "req_"
)
