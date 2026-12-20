// Package runtime defines the minimal agent-runtime HTTP/SSE abstraction used
// by the coordinator. It must not import scheduler or store; concrete clients
// live in agentruntime and platoon.
package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// ErrPhysicalUnsupported marks a runtime that does not implement the §10.3
// session export/import endpoints. Callers keep the logical handoff path.
var ErrPhysicalUnsupported = errors.New("agent-runtime: physical session migration unsupported")

// RuntimeClient is the agent-runtime surface fleet depends on (§4.5/§8.1).
type RuntimeClient interface {
	Health(ctx context.Context) error
	Version(ctx context.Context) (RuntimeVersion, error)
	CreateSession(ctx context.Context, req CreateSessionRequest) (Session, error)
	GetSession(ctx context.Context, id string) (Session, error)
	SubmitTurn(ctx context.Context, sessionID, input, idempotencyKey string) (Turn, error)
	GetTurn(ctx context.Context, sessionID, turnID string) (Turn, error)
	ListTurns(ctx context.Context, sessionID string, afterSeq int64, limit int) ([]Turn, int64, error)
	ListMessages(ctx context.Context, sessionID string, afterSeq int64, limit int) ([]Message, int64, error)
	Events(ctx context.Context, sessionID string, afterEventID int64) (<-chan Event, error)
	Cancel(ctx context.Context, sessionID string) (int, error)
	Complete(ctx context.Context, sessionID string) error
	Usage(ctx context.Context, sessionID string) (domain.Usage, error)
}

// RuntimeVersion is the subset of GET /v1/version that fleet records.
type RuntimeVersion struct {
	Version       string `json:"version"`
	Commit        string `json:"commit"`
	BuildDate     string `json:"build_date"`
	SchemaVersion int    `json:"schema_version"`
	GOOS          string `json:"goos,omitempty"`
	GOARCH        string `json:"goarch,omitempty"`
}

// HTTPError is a non-2xx response from an agent-runtime node. The prober uses
// Status to distinguish authentication failures (quarantine) from transient
// reachability failures (retry).
type HTTPError struct {
	Status  int
	Code    string
	Message string
}

func (e *HTTPError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("agent-runtime: HTTP %d %s: %s", e.Status, e.Code, e.Message)
	}
	return fmt.Sprintf("agent-runtime: HTTP %d", e.Status)
}

// CreateSessionRequest is the POST /v1/sessions body.
type CreateSessionRequest struct {
	Title        string            `json:"title"`
	Provider     string            `json:"provider"`
	Model        string            `json:"model"`
	SystemPrompt string            `json:"system_prompt"`
	Workspace    string            `json:"workspace"`
	Metadata     map[string]string `json:"metadata,omitempty"`
}

// Session is the subset of a runtime session fleet stores.
type Session struct {
	ID        string            `json:"id"`
	Status    string            `json:"status"`
	Provider  string            `json:"provider"`
	Model     string            `json:"model"`
	Workspace string            `json:"workspace"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	Usage     domain.Usage      `json:"usage"`
}

// Turn is the subset of a runtime turn fleet stores.
type Turn struct {
	ID           string `json:"id"`
	Seq          int64  `json:"seq"`
	Status       string `json:"status"` // queued|running|completed|failed|cancelled|interrupted
	FinishReason string `json:"finish_reason"`
	ErrorCode    string `json:"error_code"`
	ErrorMessage string `json:"error_message"`
}

// Message is the subset of a runtime message needed for result extraction.
type Message struct {
	ID         string `json:"id"`
	TurnID     string `json:"turn_id"`
	Seq        int64  `json:"seq"`
	Role       string `json:"role"`
	Content    string `json:"content"`
	Name       string `json:"name,omitempty"`
	ToolCallID string `json:"tool_call_id,omitempty"`
}

// Event is one SSE event.
type Event struct {
	ID   int64           `json:"id"`
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

// EventStream is an opened runtime SSE subscription. ReplayTruncated mirrors
// X-SSE-Replay-Truncated; when true the caller must reconcile through the
// messages/turns endpoints because the server dropped older retained events.
type EventStream struct {
	Events          <-chan Event
	ReplayTruncated bool
}

// EventStreamer is implemented by clients that can expose SSE response
// metadata. RuntimeClient.Events remains the minimal streaming surface.
type EventStreamer interface {
	StreamEvents(ctx context.Context, sessionID string, afterEventID int64) (EventStream, error)
}

// SessionBundleVersion is the fleet-side §10.3 bundle contract version. The
// concrete fields are negotiated with agent-runtime; unknown fields are
// ignored by both sides.
const SessionBundleVersion = 1

// WorkspaceBundle carries a workspace reference only. Fleet never unzips an
// archive or runs commands: the node generates and verifies it.
type WorkspaceBundle struct {
	Mode   string `json:"mode"` // shared|archive|none
	Ref    string `json:"ref,omitempty"`
	SHA256 string `json:"sha256,omitempty"`
}

// SessionBundle is the export/import payload for physical session migration
// (§10.3). It is an opaque runtime-owned snapshot from fleet's point of view:
// fleet records the reference and never writes the runtime database.
type SessionBundle struct {
	Version    int             `json:"version"`
	TaskID     string          `json:"task_id,omitempty"`
	SourceNode string          `json:"source_node,omitempty"`
	Session    Session         `json:"session"`
	Messages   []Message       `json:"messages"`
	Turns      []Turn          `json:"turns,omitempty"`
	Usage      domain.Usage    `json:"usage"`
	Workspace  WorkspaceBundle `json:"workspace"`
}

// SessionTransfer is the optional physical-migration surface. Clients that do
// not implement it (platoon, older adapters) keep the logical MVP behavior.
// ImportSession must be atomic on the runtime side and idempotent per key.
type SessionTransfer interface {
	ExportSession(ctx context.Context, sessionID string) (SessionBundle, error)
	ImportSession(ctx context.Context, bundle SessionBundle, idempotencyKey string) (Session, error)
}

// RuntimeFactory builds a client for one node (endpoint + token from config).
type RuntimeFactory interface {
	ForNode(ctx context.Context, n domain.Node) (RuntimeClient, error)
}
