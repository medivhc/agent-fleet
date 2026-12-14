// Package agentruntime is the concrete agent-runtime HTTP/SSE client. W-02
// only fixes the constructor and method set; W-12 implements the wire calls,
// SSE parsing, error classification and reconciliation.
package agentruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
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

// >>> W-12 TODO: implement the remaining §8.1 endpoints, SSE replay and error
// mapping. W-10 implements health/version because the heartbeat prober needs
// exactly those two calls.

// Health calls GET /v1/healthz. Any 2xx is healthy.
func (c *Client) Health(ctx context.Context) error {
	req, err := c.request(ctx, http.MethodGet, "/v1/healthz", nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("agentruntime.Health: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return decodeHTTPError(resp)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return nil
}

// Version calls GET /v1/version.
func (c *Client) Version(ctx context.Context) (runtime.RuntimeVersion, error) {
	var v runtime.RuntimeVersion
	if err := c.getJSON(ctx, "/v1/version", &v); err != nil {
		return runtime.RuntimeVersion{}, fmt.Errorf("agentruntime.Version: %w", err)
	}
	return v, nil
}

func (c *Client) request(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return nil, fmt.Errorf("agentruntime: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	return req, nil
}

func (c *Client) getJSON(ctx context.Context, path string, out any) error {
	req, err := c.request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return decodeHTTPError(resp)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	return nil
}

// decodeHTTPError maps the runtime error envelope (§8.6) onto runtime.HTTPError.
func decodeHTTPError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
	out := runtime.HTTPError{Status: resp.StatusCode, Message: strings.TrimSpace(string(body))}
	var envelope struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &envelope) == nil && envelope.Error.Code != "" {
		out.Code = envelope.Error.Code
		out.Message = envelope.Error.Message
	}
	return &out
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
