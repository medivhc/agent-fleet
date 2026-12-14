package domain

import (
	"encoding/json"
	"time"
)

// ResultStatus is the task-level result classification.
type ResultStatus string

const (
	ResultSucceeded ResultStatus = "succeeded"
	ResultFailed    ResultStatus = "failed"
	ResultCancelled ResultStatus = "cancelled"
	ResultPartial   ResultStatus = "partial" // child aggregation allows partial success
)

// Usage is the runtime token/cost accounting for one attempt or one task.
type Usage struct {
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	TotalTokens      int64   `json:"total_tokens"`
	CostUSD          float64 `json:"cost_usd"`
}

// ArtifactRef is a declared, verifiable output reference. MVP stores only
// references the agent explicitly declared; fleet never fabricates content.
type ArtifactRef struct {
	Kind     string            `json:"kind"` // file|diff|url|text
	URI      string            `json:"uri"`
	SHA256   string            `json:"sha256,omitempty"`
	Size     int64             `json:"size,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// RuntimeRef points at the agent-runtime session/turn that produced a result.
type RuntimeRef struct {
	NodeID    NodeID `json:"node_id"`
	SessionID string `json:"session_id"`
	TurnID    string `json:"turn_id"`
}

// ChildResult is the summarized outcome of a direct child task.
type ChildResult struct {
	TaskID  TaskID     `json:"task_id"`
	Status  TaskState  `json:"status"`
	Summary string     `json:"summary,omitempty"`
	Error   *TaskError `json:"error,omitempty"`
}

// TaskResult is the final or attempt-level result.
type TaskResult struct {
	Status     ResultStatus    `json:"status"`
	Summary    string          `json:"summary"`
	Output     json.RawMessage `json:"output,omitempty"`
	Artifacts  []ArtifactRef   `json:"artifacts,omitempty"`
	Usage      Usage           `json:"usage"`
	Runtime    *RuntimeRef     `json:"runtime,omitempty"`
	Children   []ChildResult   `json:"children,omitempty"`
	Attempt    int             `json:"attempt"`
	Truncated  bool            `json:"truncated,omitempty"`
	FinishedAt time.Time       `json:"finished_at"`
}

// TaskError is the stable error shape returned by the API and stored on tasks.
type TaskError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
	NodeID    NodeID `json:"node_id,omitempty"`
	Attempt   int    `json:"attempt,omitempty"`
}

// MigrationMode selects logical (MVP) or physical (V2) session migration.
type MigrationMode string

const (
	MigrationLogical  MigrationMode = "logical"
	MigrationPhysical MigrationMode = "physical"
)

// MigrationState is the durable state of a session_migrations row.
type MigrationState string

const (
	MigrationPlanned    MigrationState = "planned"
	MigrationExtracting MigrationState = "extracting"
	MigrationSeeding    MigrationState = "seeding"
	MigrationVerifying  MigrationState = "verifying"
	MigrationCompleted  MigrationState = "completed"
	MigrationFailed     MigrationState = "failed"
)

// Migration is the store-level record of one session migration.
type Migration struct {
	ID          MigrationID
	TaskID      TaskID
	AttemptID   *AttemptID
	FromNode    NodeID
	ToNode      NodeID
	Mode        MigrationMode
	State       MigrationState
	BundleRef   string
	LastError   string
	CreatedAt   time.Time
	UpdatedAt   time.Time
	CompletedAt *time.Time
}
