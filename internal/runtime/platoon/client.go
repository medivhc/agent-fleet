package platoon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

const (
	maxRequestBytes  = 1 << 20
	maxResponseBytes = 4 << 20
)

// ErrCancelUnsupported marks platoon deployments without a cancel endpoint.
// Callers should record cancel_unsupported and keep polling for a terminal
// state instead of failing the fleet attempt immediately (§12.8).
var ErrCancelUnsupported = errors.New("platoon: cancel unsupported")

// Options configures one platoon HTTP client. Token is handed over in memory
// and must never be persisted or logged.
type Options struct {
	BaseURL    string
	Token      string
	HTTPClient *http.Client
}

// Client is the fleet-side HTTP adapter for platoon acting as an executor.
// It implements the task-shaped surface from §12.8: POST /tasks, GET
// /tasks/{id} and best-effort POST /tasks/{id}/cancel.
type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

// SubmitRequest is the POST /tasks body: platoon owns the acceptance chain.
type SubmitRequest struct {
	Goal       string `json:"goal"`
	Acceptance string `json:"acceptance,omitempty"`
	To         string `json:"to,omitempty"`
}

// Result is the terminal (or partial) outcome platoon returns. Fleet only
// maps it; fleet never re-runs pm/qa acceptance.
type Result struct {
	Status     domain.ResultStatus  `json:"status,omitempty"`
	Summary    string               `json:"summary,omitempty"`
	Output     json.RawMessage      `json:"output,omitempty"`
	Artifacts  []domain.ArtifactRef `json:"artifacts,omitempty"`
	Usage      domain.Usage         `json:"usage"`
	FinishedAt *time.Time           `json:"finished_at,omitempty"`
}

// SnapshotError is the error object carried by a failed task snapshot.
type SnapshotError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

// TaskSnapshot is the subset of platoon's task representation fleet relies on.
type TaskSnapshot struct {
	ID        string         `json:"id"`
	Status    string         `json:"status"`
	Result    *Result        `json:"result,omitempty"`
	Error     *SnapshotError `json:"error,omitempty"`
	UpdatedAt *time.Time     `json:"updated_at,omitempty"`
}

// HTTPError is a non-2xx platoon HTTP response. Retryable mirrors platoon's
// error envelope when present.
type HTTPError struct {
	Status    int
	Code      string
	Message   string
	Retryable bool
}

func (e *HTTPError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("platoon: HTTP %d %s: %s", e.Status, e.Code, e.Message)
	}
	return fmt.Sprintf("platoon: HTTP %d", e.Status)
}

// New validates options and returns a client. The default HTTP timeout keeps a
// hung poll bounded; callers still pass context deadlines.
func New(opts Options) (*Client, error) {
	base := strings.TrimRight(strings.TrimSpace(opts.BaseURL), "/")
	if base == "" {
		return nil, fmt.Errorf("platoon: base URL is required")
	}
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("platoon: base URL %q must be http(s) with a host", opts.BaseURL)
	}
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	return &Client{baseURL: base, token: strings.TrimSpace(opts.Token), http: hc}, nil
}

// SubmitTask calls POST /tasks and returns the initial 202 snapshot.
func (c *Client) SubmitTask(ctx context.Context, req SubmitRequest) (TaskSnapshot, error) {
	if strings.TrimSpace(req.Goal) == "" {
		return TaskSnapshot{}, fmt.Errorf("platoon.SubmitTask: goal is required")
	}
	raw, err := c.do(ctx, http.MethodPost, "/tasks", req)
	if err != nil {
		return TaskSnapshot{}, fmt.Errorf("platoon.SubmitTask: %w", err)
	}
	snap, err := decodeSnapshot(raw)
	if err != nil {
		return TaskSnapshot{}, fmt.Errorf("platoon.SubmitTask: %w", err)
	}
	if snap.ID == "" {
		return TaskSnapshot{}, fmt.Errorf("platoon.SubmitTask: response missing task id")
	}
	return snap, nil
}

// GetTask calls GET /tasks/{id}.
func (c *Client) GetTask(ctx context.Context, id string) (TaskSnapshot, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return TaskSnapshot{}, fmt.Errorf("platoon.GetTask: task id is required")
	}
	raw, err := c.do(ctx, http.MethodGet, "/tasks/"+url.PathEscape(id), nil)
	if err != nil {
		return TaskSnapshot{}, fmt.Errorf("platoon.GetTask: %w", err)
	}
	snap, err := decodeSnapshot(raw)
	if err != nil {
		return TaskSnapshot{}, fmt.Errorf("platoon.GetTask: %w", err)
	}
	if snap.ID == "" {
		snap.ID = id
	}
	return snap, nil
}

// CancelTask calls POST /tasks/{id}/cancel. When platoon does not expose
// cancellation, the returned error wraps both ErrCancelUnsupported and the
// HTTP error; callers should keep polling for the terminal state.
func (c *Client) CancelTask(ctx context.Context, id string) (TaskSnapshot, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return TaskSnapshot{}, fmt.Errorf("platoon.CancelTask: task id is required")
	}
	raw, err := c.do(ctx, http.MethodPost, "/tasks/"+url.PathEscape(id)+"/cancel", nil)
	if err != nil {
		var he *HTTPError
		if errors.As(err, &he) && cancelUnsupported(he) {
			return TaskSnapshot{}, fmt.Errorf("%w: %w", ErrCancelUnsupported, he)
		}
		return TaskSnapshot{}, fmt.Errorf("platoon.CancelTask: %w", err)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return TaskSnapshot{ID: id, Status: string(domain.PlatoonCancelled)}, nil
	}
	snap, err := decodeSnapshot(raw)
	if err != nil {
		return TaskSnapshot{}, fmt.Errorf("platoon.CancelTask: %w", err)
	}
	if snap.ID == "" {
		snap.ID = id
	}
	return snap, nil
}

// CancelUnsupported reports whether err means platoon lacks a cancel endpoint.
func CancelUnsupported(err error) bool {
	if errors.Is(err, ErrCancelUnsupported) {
		return true
	}
	var he *HTTPError
	if errors.As(err, &he) {
		return cancelUnsupported(he)
	}
	return false
}

func cancelUnsupported(he *HTTPError) bool {
	if he == nil {
		return false
	}
	switch he.Status {
	case http.StatusMethodNotAllowed, http.StatusNotImplemented:
		return true
	}
	switch strings.ToLower(strings.TrimSpace(he.Code)) {
	case "cancel_unsupported", "not_implemented", "method_not_allowed":
		return true
	}
	return false
}

func (c *Client) do(ctx context.Context, method, path string, body any) ([]byte, error) {
	var (
		reader io.Reader
		length int64
	)
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("encode request: %w", err)
		}
		if len(raw) > maxRequestBytes {
			return nil, fmt.Errorf("request body exceeds %d bytes", maxRequestBytes)
		}
		reader = bytes.NewReader(raw)
		length = int64(len(raw))
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
		req.ContentLength = length
	}
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	if len(raw) > maxResponseBytes {
		return nil, fmt.Errorf("response exceeds %d bytes", maxResponseBytes)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, decodeHTTPError(resp.StatusCode, raw)
	}
	return raw, nil
}

func decodeHTTPError(status int, raw []byte) *HTTPError {
	out := &HTTPError{Status: status}
	var envelope struct {
		Error struct {
			Code      string `json:"code"`
			Message   string `json:"message"`
			Retryable bool   `json:"retryable"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &envelope) == nil && envelope.Error.Code != "" {
		out.Code = envelope.Error.Code
		out.Message = envelope.Error.Message
		out.Retryable = envelope.Error.Retryable
		return out
	}
	out.Retryable = status == http.StatusTooManyRequests || status >= 500
	return out
}

// IsRetryable classifies platoon errors for polling/backoff (§8.6, §12.8):
// connection errors, HTTP 5xx and 408/429 are transient; 4xx client errors and
// context cancellation are not.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var he *HTTPError
	if errors.As(err, &he) {
		if he.Retryable {
			return true
		}
		return he.Status == http.StatusRequestTimeout ||
			he.Status == http.StatusTooManyRequests ||
			he.Status >= http.StatusInternalServerError
	}
	// Only transport-level failures are transient. Local decode/validation
	// and status-mapping errors must stop polling immediately.
	var ue *url.Error
	return errors.As(err, &ue)
}

func decodeSnapshot(raw []byte) (TaskSnapshot, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return TaskSnapshot{}, fmt.Errorf("empty response body")
	}
	var snap TaskSnapshot
	if err := json.Unmarshal(trimmed, &snap); err != nil {
		return TaskSnapshot{}, fmt.Errorf("decode snapshot: %w", err)
	}
	if snap.ID == "" {
		var envelope struct {
			Task *TaskSnapshot `json:"task"`
		}
		if err := json.Unmarshal(trimmed, &envelope); err == nil && envelope.Task != nil {
			return *envelope.Task, nil
		}
	}
	return snap, nil
}
