// Package agentruntime is the concrete agent-runtime HTTP/SSE client: session
// and turn lifecycle calls, paginated turns/messages, usage, completion,
// cancellation, SSE event streaming and runtime error-envelope mapping.
package agentruntime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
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
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	return &Client{baseURL: base, token: opts.Token, http: hc}, nil
}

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

// doJSON sends a JSON request with an optional Idempotency-Key header and
// decodes the response body. Non-2xx responses become runtime.HTTPError.
func (c *Client) doJSON(ctx context.Context, method, path, idempotencyKey string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("encode body: %w", err)
		}
		body = bytes.NewReader(raw)
	}
	req, err := c.request(ctx, method, path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return decodeHTTPError(resp)
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil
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

// CreateSession calls POST /v1/sessions.
func (c *Client) CreateSession(ctx context.Context, in runtime.CreateSessionRequest) (runtime.Session, error) {
	var out runtime.Session
	if err := c.doJSON(ctx, http.MethodPost, "/v1/sessions", "", in, &out); err != nil {
		return runtime.Session{}, fmt.Errorf("agentruntime.CreateSession: %w", err)
	}
	return out, nil
}

// GetSession calls GET /v1/sessions/{id}.
func (c *Client) GetSession(ctx context.Context, id string) (runtime.Session, error) {
	var out runtime.Session
	if err := c.getJSON(ctx, "/v1/sessions/"+id, &out); err != nil {
		return runtime.Session{}, fmt.Errorf("agentruntime.GetSession: %w", err)
	}
	return out, nil
}

// SubmitTurn calls POST /v1/sessions/{id}/turns with the caller's
// Idempotency-Key header so retries of the same attempt reuse the turn.
func (c *Client) SubmitTurn(ctx context.Context, sessionID, input, idempotencyKey string) (runtime.Turn, error) {
	var out runtime.Turn
	body := map[string]string{"input": input}
	if err := c.doJSON(ctx, http.MethodPost, "/v1/sessions/"+sessionID+"/turns", idempotencyKey, body, &out); err != nil {
		return runtime.Turn{}, fmt.Errorf("agentruntime.SubmitTurn: %w", err)
	}
	return out, nil
}

// GetTurn calls GET /v1/sessions/{id}/turns/{turn_id}.
func (c *Client) GetTurn(ctx context.Context, sessionID, turnID string) (runtime.Turn, error) {
	if sessionID == "" || turnID == "" {
		return runtime.Turn{}, fmt.Errorf("agentruntime.GetTurn: session id and turn id are required")
	}
	var out runtime.Turn
	if err := c.getJSON(ctx, "/v1/sessions/"+sessionID+"/turns/"+turnID, &out); err != nil {
		return runtime.Turn{}, fmt.Errorf("agentruntime.GetTurn: %w", err)
	}
	return out, nil
}

// ListTurns calls GET /v1/sessions/{id}/turns?after_seq=&limit= and accepts
// either {"turns":[...],"next_after_seq":n}, {"items":[...]} or a bare array.
func (c *Client) ListTurns(ctx context.Context, sessionID string, afterSeq int64, limit int) ([]runtime.Turn, int64, error) {
	if sessionID == "" {
		return nil, 0, fmt.Errorf("agentruntime.ListTurns: session id is required")
	}
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	path := "/v1/sessions/" + sessionID + "/turns?after_seq=" +
		strconv.FormatInt(afterSeq, 10) + "&limit=" + strconv.Itoa(limit)
	req, err := c.request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("agentruntime.ListTurns: %w", err)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("agentruntime.ListTurns: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, 0, decodeHTTPError(resp)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, 0, fmt.Errorf("agentruntime.ListTurns: read: %w", err)
	}
	var envelope struct {
		Turns        []runtime.Turn `json:"turns"`
		Items        []runtime.Turn `json:"items"`
		NextAfterSeq int64          `json:"next_after_seq"`
	}
	if err := json.Unmarshal(raw, &envelope); err == nil &&
		(envelope.Turns != nil || envelope.Items != nil || envelope.NextAfterSeq > 0) {
		turns := envelope.Turns
		if turns == nil {
			turns = envelope.Items
		}
		next := envelope.NextAfterSeq
		if next == 0 {
			for _, t := range turns {
				if t.Seq > next {
					next = t.Seq
				}
			}
			if next > 0 {
				next++
			}
		}
		return turns, next, nil
	}
	var flat []runtime.Turn
	if err := json.Unmarshal(raw, &flat); err != nil {
		return nil, 0, fmt.Errorf("agentruntime.ListTurns: decode: %w", err)
	}
	var next int64
	for _, t := range flat {
		if t.Seq >= next {
			next = t.Seq + 1
		}
	}
	return flat, next, nil
}

// ListMessages calls GET /v1/sessions/{id}/messages?after_seq=&limit= and
// accepts either {"messages":[...],"next_after_seq":n} or a bare array.
func (c *Client) ListMessages(ctx context.Context, sessionID string, afterSeq int64, limit int) ([]runtime.Message, int64, error) {
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	path := "/v1/sessions/" + sessionID + "/messages?after_seq=" +
		strconv.FormatInt(afterSeq, 10) + "&limit=" + strconv.Itoa(limit)
	req, err := c.request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("agentruntime.ListMessages: %w", err)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("agentruntime.ListMessages: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, 0, decodeHTTPError(resp)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, 0, fmt.Errorf("agentruntime.ListMessages: read: %w", err)
	}
	var envelope struct {
		Messages     []runtime.Message `json:"messages"`
		Items        []runtime.Message `json:"items"`
		NextAfterSeq int64             `json:"next_after_seq"`
	}
	if err := json.Unmarshal(raw, &envelope); err == nil && (envelope.Messages != nil || envelope.Items != nil || envelope.NextAfterSeq > 0) {
		msgs := envelope.Messages
		if msgs == nil {
			msgs = envelope.Items
		}
		next := envelope.NextAfterSeq
		if next == 0 {
			for _, m := range msgs {
				if m.Seq > next {
					next = m.Seq
				}
			}
			if next > 0 {
				next++
			}
		}
		return msgs, next, nil
	}
	var flat []runtime.Message
	if err := json.Unmarshal(raw, &flat); err != nil {
		return nil, 0, fmt.Errorf("agentruntime.ListMessages: decode: %w", err)
	}
	var next int64
	for _, m := range flat {
		if m.Seq >= next {
			next = m.Seq + 1
		}
	}
	return flat, next, nil
}

// StreamEvents opens the SSE stream at GET /v1/sessions/{id}/events and
// exposes replay metadata. The returned channel closes when the stream ends or
// ctx is cancelled. A zero HTTP timeout is used for the streaming request even
// if the JSON client has one, because a long turn can easily outlive a
// request/response timeout.
func (c *Client) StreamEvents(ctx context.Context, sessionID string, afterEventID int64) (runtime.EventStream, error) {
	if sessionID == "" {
		return runtime.EventStream{}, fmt.Errorf("agentruntime.Events: session id is required")
	}
	path := "/v1/sessions/" + sessionID + "/events?after_event_id=" + strconv.FormatInt(afterEventID, 10)
	req, err := c.request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return runtime.EventStream{}, fmt.Errorf("agentruntime.Events: %w", err)
	}
	req.Header.Set("Accept", "text/event-stream")
	if afterEventID > 0 {
		req.Header.Set("Last-Event-ID", strconv.FormatInt(afterEventID, 10))
	}
	hc := *c.http
	hc.Timeout = 0
	resp, err := hc.Do(req)
	if err != nil {
		return runtime.EventStream{}, fmt.Errorf("agentruntime.Events: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		return runtime.EventStream{}, fmt.Errorf("agentruntime.Events: %w", decodeHTTPError(resp))
	}
	truncated := strings.EqualFold(strings.TrimSpace(resp.Header.Get("X-SSE-Replay-Truncated")), "true")
	out := make(chan runtime.Event)
	go func() {
		defer close(out)
		defer resp.Body.Close()
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
		var (
			id   int64
			typ  string
			data []byte
		)
		emit := func() bool {
			if typ == "" && len(data) == 0 {
				id, typ, data = 0, "", nil
				return true
			}
			ev := runtime.Event{ID: id, Type: typ, Data: append(json.RawMessage(nil), data...)}
			if ev.Type == "" || ev.ID == 0 {
				var nested runtime.Event
				if json.Unmarshal(data, &nested) == nil {
					if ev.Type == "" {
						ev.Type = nested.Type
					}
					if ev.ID == 0 {
						ev.ID = nested.ID
					}
				}
			}
			id, typ, data = 0, "", nil
			select {
			case out <- ev:
				return true
			case <-ctx.Done():
				return false
			}
		}
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				if !emit() {
					return
				}
				continue
			}
			if strings.HasPrefix(line, ":") {
				continue
			}
			field, value, ok := strings.Cut(line, ":")
			if !ok {
				continue
			}
			value = strings.TrimPrefix(value, " ")
			switch field {
			case "id":
				if n, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64); err == nil {
					id = n
				}
			case "event":
				typ = strings.TrimSpace(value)
			case "data":
				if len(data) > 0 {
					data = append(data, '\n')
				}
				data = append(data, value...)
			}
		}
		if len(data) > 0 || typ != "" {
			emit()
		}
	}()
	return runtime.EventStream{Events: out, ReplayTruncated: truncated}, nil
}

// Events opens the SSE stream and returns only its event channel. Callers
// that need X-SSE-Replay-Truncated use StreamEvents.
func (c *Client) Events(ctx context.Context, sessionID string, afterEventID int64) (<-chan runtime.Event, error) {
	stream, err := c.StreamEvents(ctx, sessionID, afterEventID)
	if err != nil {
		return nil, err
	}
	return stream.Events, nil
}

var _ runtime.EventStreamer = (*Client)(nil)

// Cancel calls POST /v1/sessions/{id}/cancel and returns the number of
// cancelled running+queued turns reported by the node.
func (c *Client) Cancel(ctx context.Context, sessionID string) (int, error) {
	var out struct {
		Cancelled int `json:"cancelled"`
	}
	if err := c.doJSON(ctx, http.MethodPost, "/v1/sessions/"+sessionID+"/cancel", "", nil, &out); err != nil {
		return 0, fmt.Errorf("agentruntime.Cancel: %w", err)
	}
	return out.Cancelled, nil
}

// Complete calls POST /v1/sessions/{id}/complete, moving the session to a
// terminal state so no further turns can be submitted.
func (c *Client) Complete(ctx context.Context, sessionID string) error {
	if sessionID == "" {
		return fmt.Errorf("agentruntime.Complete: session id is required")
	}
	if err := c.doJSON(ctx, http.MethodPost, "/v1/sessions/"+sessionID+"/complete", "", nil, nil); err != nil {
		return fmt.Errorf("agentruntime.Complete: %w", err)
	}
	return nil
}

// Usage calls GET /v1/sessions/{id}/usage and accepts either a bare Usage
// object or {"usage":{...}}. Older runtimes without the endpoint fall back to
// the usage embedded in GET /v1/sessions/{id}.
func (c *Client) Usage(ctx context.Context, sessionID string) (domain.Usage, error) {
	if sessionID == "" {
		return domain.Usage{}, fmt.Errorf("agentruntime.Usage: session id is required")
	}
	req, err := c.request(ctx, http.MethodGet, "/v1/sessions/"+sessionID+"/usage", nil)
	if err != nil {
		return domain.Usage{}, fmt.Errorf("agentruntime.Usage: %w", err)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return domain.Usage{}, fmt.Errorf("agentruntime.Usage: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		sess, serr := c.GetSession(ctx, sessionID)
		if serr != nil {
			return domain.Usage{}, fmt.Errorf("agentruntime.Usage fallback: %w", serr)
		}
		return sess.Usage, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.Usage{}, fmt.Errorf("agentruntime.Usage: %w", decodeHTTPError(resp))
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return domain.Usage{}, fmt.Errorf("agentruntime.Usage: read: %w", err)
	}
	var envelope struct {
		Usage *domain.Usage `json:"usage"`
	}
	if err := json.Unmarshal(raw, &envelope); err == nil && envelope.Usage != nil {
		return *envelope.Usage, nil
	}
	var direct domain.Usage
	if err := json.Unmarshal(raw, &direct); err != nil {
		return domain.Usage{}, fmt.Errorf("agentruntime.Usage: decode: %w", err)
	}
	return direct, nil
}
