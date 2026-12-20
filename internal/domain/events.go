package domain

import (
	"context"
	"encoding/json"
	"time"
)

// TaskEvent is the per-task append-only event stream. Seq starts at 1 and is
// also the SSE Last-Event-ID. Events are for audit/display, never recovery.
type TaskEvent struct {
	TaskID    TaskID
	Seq       int64
	AttemptID *AttemptID
	Type      string
	Payload   json.RawMessage
	CreatedAt time.Time
}

// Stable task event type strings; tests may assert them literally.
const (
	EventTaskCreated       = "task.created"
	EventTaskQueued        = "task.queued"
	EventTaskRouted        = "task.routed"
	EventTaskDispatched    = "task.dispatched"
	EventTaskRunning       = "task.running"
	EventTaskProgress      = "task.progress"
	EventTaskRetry         = "task.retry"
	EventTaskMigrating     = "task.migrating"
	EventTaskMigrated      = "task.migrated"
	EventTaskSucceeded     = "task.succeeded"
	EventTaskFailed        = "task.failed"
	EventTaskCancelled     = "task.cancelled"
	EventTaskCancelError   = "cancel_error"
	EventTaskAwaitingHuman = "task.awaiting_human"
)

// EventSink pushes events to SSE subscribers, metrics or audit. Implementations
// must be non-blocking or bounded; the event hub does not persist in memory.
type EventSink interface {
	Publish(ctx context.Context, e TaskEvent)
}
