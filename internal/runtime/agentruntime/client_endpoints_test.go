package agentruntime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/runtime"
)

func TestTurnEndpointsAndSSE(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if got := r.Header.Get("Authorization"); got != "Bearer tok" {
			t.Errorf("Authorization = %q", got)
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sessions/ses_1/turns/trn_1":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"trn_1","seq":1,"status":"completed","finish_reason":"stop"}`)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sessions/ses_1/turns":
			if got := r.URL.Query().Get("after_seq"); got != "2" {
				t.Errorf("after_seq = %q", got)
			}
			if got := r.URL.Query().Get("limit"); got != "5" {
				t.Errorf("limit = %q", got)
			}
			_, _ = io.WriteString(w, `{"turns":[{"id":"trn_2","seq":3,"status":"running"}],"next_after_seq":4}`)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sessions/ses_2/turns":
			_, _ = io.WriteString(w, `[{"id":"trn_9","seq":9,"status":"queued"}]`)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sessions/ses_1/events":
			if got := r.Header.Get("Accept"); got != "text/event-stream" {
				t.Errorf("Accept = %q", got)
			}
			if got := r.Header.Get("Last-Event-ID"); got != "7" {
				t.Errorf("Last-Event-ID = %q", got)
			}
			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)
			_, _ = io.WriteString(w, "id: 8\nevent: turn.completed\ndata: {\"status\":\"completed\"}\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			_, _ = io.WriteString(w, "id: 9\ndata: {\"id\":9,\"type\":\"turn.failed\",\"data\":{\"code\":\"provider_error\"}}\n\n")
			if flusher != nil {
				flusher.Flush()
			}
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sessions/ses_1/complete":
			if r.Body != nil {
				_, _ = io.Copy(io.Discard, r.Body)
			}
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c, err := New(Options{BaseURL: srv.URL, Token: "tok", HTTPClient: &http.Client{Timeout: 2 * time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	turn, err := c.GetTurn(ctx, "ses_1", "trn_1")
	if err != nil {
		t.Fatalf("GetTurn: %v", err)
	}
	if turn.ID != "trn_1" || turn.Status != "completed" || turn.FinishReason != "stop" {
		t.Fatalf("GetTurn = %+v", turn)
	}
	if _, err := c.GetTurn(ctx, "", "trn_1"); err == nil {
		t.Fatal("GetTurn with empty session succeeded")
	}

	turns, next, err := c.ListTurns(ctx, "ses_1", 2, 5)
	if err != nil {
		t.Fatalf("ListTurns: %v", err)
	}
	if len(turns) != 1 || turns[0].ID != "trn_2" || next != 4 {
		t.Fatalf("ListTurns = %+v next=%d", turns, next)
	}
	flat, flatNext, err := c.ListTurns(ctx, "ses_2", 0, 0)
	if err != nil {
		t.Fatalf("ListTurns bare array: %v", err)
	}
	if len(flat) != 1 || flat[0].ID != "trn_9" || flatNext != 10 {
		t.Fatalf("ListTurns bare = %+v next=%d", flat, flatNext)
	}

	if err := c.Complete(ctx, "ses_1"); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if err := c.Complete(ctx, ""); err == nil {
		t.Fatal("Complete with empty session succeeded")
	}

	events, err := c.Events(ctx, "ses_1", 7)
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	got := make([]runtime.Event, 0, 2)
	for ev := range events {
		got = append(got, ev)
	}
	if len(got) != 2 {
		t.Fatalf("events = %+v, want 2", got)
	}
	if got[0].ID != 8 || got[0].Type != "turn.completed" ||
		!strings.Contains(string(got[0].Data), `"completed"`) {
		t.Fatalf("first event = %+v data=%s", got[0], got[0].Data)
	}
	if got[1].ID != 9 || got[1].Type != "turn.failed" ||
		!strings.Contains(string(got[1].Data), `"provider_error"`) {
		t.Fatalf("second event = %+v data=%s", got[1], got[1].Data)
	}
	if _, err := c.Events(ctx, "", 0); err == nil {
		t.Fatal("Events with empty session succeeded")
	}
	if calls.Load() == 0 {
		t.Fatal("server never called")
	}
}

func TestStreamEventsReplayTruncatedHeader(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/sessions/ses_t/events" {
			http.NotFound(w, r)
			return
		}
		if got := r.URL.Query().Get("after_event_id"); got != "12" {
			t.Errorf("after_event_id = %q, want 12", got)
		}
		if got := r.Header.Get("Last-Event-ID"); got != "12" {
			t.Errorf("Last-Event-ID = %q, want 12", got)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("X-SSE-Replay-Truncated", "true")
		_, _ = io.WriteString(w, "id: 300\nevent: message.delta\ndata: {\"turn_id\":\"trn_1\",\"delta\":\"hi\"}\n\n")
	}))
	defer srv.Close()
	c, err := New(Options{BaseURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := c.StreamEvents(context.Background(), "ses_t", 12)
	if err != nil {
		t.Fatalf("StreamEvents: %v", err)
	}
	if !stream.ReplayTruncated {
		t.Fatal("ReplayTruncated = false, want true")
	}
	got := make([]runtime.Event, 0, 1)
	for ev := range stream.Events {
		got = append(got, ev)
	}
	if len(got) != 1 || got[0].ID != 300 || got[0].Type != "message.delta" ||
		!strings.Contains(string(got[0].Data), `"delta":"hi"`) {
		t.Fatalf("events = %+v", got)
	}
}

func TestUsageEnvelopeDirectAndFallback(t *testing.T) {
	want := domain.Usage{PromptTokens: 3, CompletionTokens: 4, TotalTokens: 7, CostUSD: 0.5}
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/sessions/ses_u/usage" && mode.Load() == 0:
			_, _ = io.WriteString(w, `{"usage":{"prompt_tokens":3,"completion_tokens":4,"total_tokens":7,"cost_usd":0.5}}`)
		case r.URL.Path == "/v1/sessions/ses_u/usage" && mode.Load() == 1:
			_, _ = io.WriteString(w, `{"prompt_tokens":3,"completion_tokens":4,"total_tokens":7,"cost_usd":0.5}`)
		case r.URL.Path == "/v1/sessions/ses_u/usage" && mode.Load() == 2:
			http.NotFound(w, r)
		case r.URL.Path == "/v1/sessions/ses_u" && mode.Load() == 2:
			body, _ := json.Marshal(runtime.Session{ID: "ses_u", Usage: want})
			_, _ = w.Write(body)
		case r.URL.Path == "/v1/sessions/ses_u/usage" && mode.Load() == 3:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":{"code":"unauthorized","message":"bad token"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	c, err := New(Options{BaseURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for m := int32(0); m <= 2; m++ {
		mode.Store(m)
		got, err := c.Usage(ctx, "ses_u")
		if err != nil {
			t.Fatalf("Usage mode %d: %v", m, err)
		}
		if got != want {
			t.Fatalf("Usage mode %d = %+v, want %+v", m, got, want)
		}
	}
	mode.Store(3)
	_, err = c.Usage(ctx, "ses_u")
	var he *runtime.HTTPError
	if !errors.As(err, &he) || he.Status != http.StatusUnauthorized || he.Code != "unauthorized" {
		t.Fatalf("Usage auth error = %v", err)
	}
	if _, err := c.Usage(ctx, ""); err == nil {
		t.Fatal("Usage with empty session succeeded")
	}
}
