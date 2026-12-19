package domain

import (
	"fmt"
	"strings"
)

// PlatoonStatus is the task status vocabulary exposed by platoon (§12.8).
// Fleet treats platoon's acceptance chain (pm/qa accept/reject) as authoritative:
// only "succeeded" means accepted; "delivered" is still in progress.
type PlatoonStatus string

const (
	PlatoonAccepted  PlatoonStatus = "accepted"
	PlatoonRunning   PlatoonStatus = "running"
	PlatoonDelivered PlatoonStatus = "delivered"
	PlatoonSucceeded PlatoonStatus = "succeeded"
	PlatoonFailed    PlatoonStatus = "failed"
	PlatoonCancelled PlatoonStatus = "cancelled"
)

// PlatoonMapping maps one platoon status onto fleet's attempt/task states.
type PlatoonMapping struct {
	Status       PlatoonStatus
	AttemptState AttemptState
	TaskState    TaskState
	Terminal     bool
	Delivered    bool
	Accepted     bool // platoon's internal acceptance chain finished successfully
}

// MapPlatoonStatus converts a platoon task status to fleet states. Unknown
// statuses return an error instead of guessing a terminal state. "delivered"
// explicitly stays non-terminal: fleet must wait for platoon's acceptance
// chain to report succeeded/failed rather than re-running acceptance itself.
func MapPlatoonStatus(raw string) (PlatoonMapping, error) {
	s := PlatoonStatus(strings.ToLower(strings.TrimSpace(raw)))
	switch s {
	case PlatoonAccepted:
		return PlatoonMapping{
			Status:       s,
			AttemptState: AttemptDispatching,
			TaskState:    TaskQueued,
		}, nil
	case PlatoonRunning:
		return PlatoonMapping{
			Status:       s,
			AttemptState: AttemptRunning,
			TaskState:    TaskRunning,
		}, nil
	case PlatoonDelivered:
		return PlatoonMapping{
			Status:       s,
			AttemptState: AttemptRunning,
			TaskState:    TaskRunning,
			Delivered:    true,
		}, nil
	case PlatoonSucceeded:
		return PlatoonMapping{
			Status:       s,
			AttemptState: AttemptSucceeded,
			TaskState:    TaskSucceeded,
			Terminal:     true,
			Delivered:    true,
			Accepted:     true,
		}, nil
	case PlatoonFailed:
		return PlatoonMapping{
			Status:       s,
			AttemptState: AttemptFailed,
			TaskState:    TaskFailed,
			Terminal:     true,
		}, nil
	case PlatoonCancelled:
		return PlatoonMapping{
			Status:       s,
			AttemptState: AttemptCancelled,
			TaskState:    TaskCancelled,
			Terminal:     true,
		}, nil
	default:
		return PlatoonMapping{}, fmt.Errorf("domain.MapPlatoonStatus: unknown platoon status %q", raw)
	}
}

// FleetTaskToPlatoon maps a fleet task state to the status platoon polls from
// the fleet-as-executor facade. Fleet does not run platoon's pm/qa acceptance
// chain, so succeeded/failed are final; awaiting_human is reported as failed.
func FleetTaskToPlatoon(s TaskState) PlatoonStatus {
	switch s {
	case TaskQueued, TaskScheduled, TaskDispatching, TaskRetryWait:
		return PlatoonAccepted
	case TaskRunning, TaskAggregating:
		return PlatoonRunning
	case TaskSucceeded:
		return PlatoonSucceeded
	case TaskFailed, TaskAwaitingHuman:
		return PlatoonFailed
	case TaskCancelled:
		return PlatoonCancelled
	default:
		return PlatoonAccepted
	}
}
