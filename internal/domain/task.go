package domain

import "time"

// TaskState is the task lifecycle state (§5.1/§5.2). Only the scheduler and
// reconciler may change it; HTTP handlers only create (queued), cancel and
// request a manual retry.
type TaskState string

const (
	TaskQueued        TaskState = "queued"
	TaskScheduled     TaskState = "scheduled"
	TaskDispatching   TaskState = "dispatching"
	TaskRunning       TaskState = "running"
	TaskAggregating   TaskState = "aggregating"
	TaskRetryWait     TaskState = "retry_wait"
	TaskSucceeded     TaskState = "succeeded"
	TaskFailed        TaskState = "failed"
	TaskCancelled     TaskState = "cancelled"
	TaskAwaitingHuman TaskState = "awaiting_human"
)

// AttemptState is the lifecycle state of one dispatch attempt.
type AttemptState string

const (
	AttemptDispatching AttemptState = "dispatching"
	AttemptRunning     AttemptState = "running"
	AttemptSucceeded   AttemptState = "succeeded"
	AttemptFailed      AttemptState = "failed"
	AttemptCancelled   AttemptState = "cancelled"
	AttemptLost        AttemptState = "lost" // node lost / runtime session 404
)

// CapabilityRequest is the routing constraint carried by a task.
type CapabilityRequest struct {
	Required  map[string]string `json:"required,omitempty"`
	Preferred map[string]string `json:"preferred,omitempty"`
}

// DefaultMaxInfraFailures is the independent infrastructure failure budget
// used when max_infra_failures is omitted (§9.4).
const DefaultMaxInfraFailures = 5

// Task is the durable task record. Attempts is monotonic; attempt_no starts
// at 1 and MaxAttempts must be >= 1.
type Task struct {
	ID                TaskID
	ParentID          *TaskID
	RootID            TaskID
	Issuer            string // human / platoon / nexus / ci / node id
	Source            string // api / platoon / cli
	IdempotencyKey    string
	Goal              string
	Acceptance        string
	Capabilities      CapabilityRequest
	Inputs            []ArtifactRef
	Priority          int
	State             TaskState
	StateReason       string
	Attempts          int
	MaxAttempts       int
	InfraFailures     int           // attempts that failed on node/transport infrastructure (§9.4)
	MaxInfraFailures  int           // independent infrastructure failure budget (default 5)
	Timeout           time.Duration // per-attempt wall clock limit
	ResultFormat      string        // text|json
	Aggregation       string        // none|all_success|any_success|quorum
	MinRuntimeVersion string        // runtime version floor (§7.2 #5), canonical major.minor.patch or empty
	AssignedNode      *NodeID
	RuntimeSessionID  string
	RuntimeTurnID     string
	Result            *TaskResult
	UsageTotal        Usage // sum over all attempts (billing view)
	UsageWinning      Usage // winning attempt (result view)
	LastError         *TaskError
	Deadline          *time.Time
	NextAttemptAt     *time.Time
	LeaseOwner        string
	LeaseUntil        *time.Time
	Version           int64
	Metadata          map[string]string
	CreatedAt         time.Time
	UpdatedAt         time.Time
	StartedAt         *time.Time
	FinishedAt        *time.Time
}

// DeadlineExceeded reports whether now is at or past the task's optional
// deadline. A task without a deadline never expires.
func (t Task) DeadlineExceeded(now time.Time) bool {
	return t.Deadline != nil && !now.Before(*t.Deadline)
}

// Attempt is one dispatch of a task to one node.
type Attempt struct {
	ID               AttemptID
	TaskID           TaskID
	Number           int
	NodeID           NodeID
	State            AttemptState
	IdempotencyKey   string
	RuntimeSessionID string
	RuntimeTurnID    string
	LastEventID      int64
	LastMessageSeq   int64
	DispatchAt       *time.Time
	StartedAt        *time.Time
	FinishedAt       *time.Time
	Result           *TaskResult
	Error            *TaskError
	Usage            Usage
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// TaskFilter is the store query filter for task lists.
type TaskFilter struct {
	State    TaskState
	ParentID *TaskID
	Issuer   string
	Limit    int
	After    string
}

// Claim is the atomic result of a claim transaction: the task has moved to
// scheduled and the attempt row has been inserted.
type Claim struct {
	Task    Task
	Attempt Attempt
}

// IdempotencyRecord stores the first response for (scope, key).
type IdempotencyRecord struct {
	Scope        string
	Key          string
	RequestHash  string
	Status       int
	ResponseJSON []byte
	CreatedAt    time.Time
	ExpiresAt    time.Time
}
