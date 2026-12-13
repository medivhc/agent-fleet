// Package agentruntime is the concrete agent-runtime HTTP/SSE client. W-02
// only fixes the constructor and method set; W-12 implements the wire calls,
// SSE parsing, error classification and reconciliation.
package agentruntime

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/runtime"
)

// Options configures one node client. Token is the per-node bearer token and
// must never be logged or persisted.
type Options struct {
	BaseURL    string
	Token      string
	HTTPClient *http.Client
}

// Client implements runtime.RuntimeClient for one agent-runtime node.
type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

var _ runtime.RuntimeClient = (*Client)(nil)

// New validates the endpoint and returns a client. The HTTP client defaults to
// a caller-supplied timeout.
func New(opts Options) (*Client, error) {
	base := strings.TrimRight(strings.TrimSpace(opts.BaseURL), "/")
	if base == "" {
		return nil, fmt.Errorf("agentruntime: base URL is required")
	}
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		return nil, fmt.Errorf("agentruntime: base URL %q must be http(s)", opts.BaseURL)
	}
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second} // W-12 refines per-call timeouts
	}
	return &Client{baseURL: base, token: opts.Token, http: hc}, nil
}

// >>> W-12 TODO: implement the §8.1 endpoints, SSE replay and error mapping.

func (c *Client) Health(context.Context) error {
	return fmt.Errorf("agentruntime.Health: %w", domain.ErrNotImplemented)
}

func (c *Client) Version(context.Context) (runtime.RuntimeVersion, error) {
	return runtime.RuntimeVersion{}, fmt.Errorf("agentruntime.Version: %w", domain.ErrNotImplemented)
}

func (c *Client) CreateSession(context.Context, runtime.CreateSessionRequest) (runtime.Session, error) {
	return runtime.Session{}, fmt.Errorf("agentruntime.CreateSession: %w", domain.ErrNotImplemented)
}

func (c *Client) GetSession(context.Context, string) (runtime.Session, error) {
	return runtime.Session{}, fmt.Errorf("agentruntime.GetSession: %w", domain.ErrNotImplemented)
}

func (c *Client) SubmitTurn(context.Context, string, string, string) (runtime.Turn, error) {
	return runtime.Turn{}, fmt.Errorf("agentruntime.SubmitTurn: %w", domain.ErrNotImplemented)
}

func (c *Client) GetTurn(context.Context, string, string) (runtime.Turn, error) {
	return runtime.Turn{}, fmt.Errorf("agentruntime.GetTurn: %w", domain.ErrNotImplemented)
}

func (c *Client) ListTurns(context.Context, string, int64, int) ([]runtime.Turn, int64, error) {
	return nil, 0, fmt.Errorf("agentruntime.ListTurns: %w", domain.ErrNotImplemented)
}

func (c *Client) ListMessages(context.Context, string, int64, int) ([]runtime.Message, int64, error) {
	return nil, 0, fmt.Errorf("agentruntime.ListMessages: %w", domain.ErrNotImplemented)
}

func (c *Client) Events(context.Context, string, int64) (<-chan runtime.Event, error) {
	return nil, fmt.Errorf("agentruntime.Events: %w", domain.ErrNotImplemented)
}

func (c *Client) Cancel(context.Context, string) (int, error) {
	return 0, fmt.Errorf("agentruntime.Cancel: %w", domain.ErrNotImplemented)
}

func (c *Client) Complete(context.Context, string) error {
	return fmt.Errorf("agentruntime.Complete: %w", domain.ErrNotImplemented)
}

func (c *Client) Usage(context.Context, string) (domain.Usage, error) {
	return domain.Usage{}, fmt.Errorf("agentruntime.Usage: %w", domain.ErrNotImplemented)
}
