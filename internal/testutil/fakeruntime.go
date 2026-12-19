package testutil

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/medivhc/agent-fleet/internal/runtime"
)

// FakeRuntime is an in-memory httptest agent-runtime used by registry, results,
// migration and API tests. It models health/version plus the session, turn,
// message and cancel endpoints W-13 depends on.
type FakeRuntime struct {
	Server  *httptest.Server
	Version runtime.RuntimeVersion

	mu           sync.Mutex
	seq          int
	sessions     map[string]*fakeSession
	idempotency  map[string]runtime.Turn // sessionID + "|" + Idempotency-Key
	turnStatus   string
	failCreate   bool
	failSubmit   bool
	submitted    []SubmittedTurn
	cancelCalls  int
	createInputs []runtime.CreateSessionRequest
}

type fakeSession struct {
	session  runtime.Session
	turns    []runtime.Turn
	messages []runtime.Message
}

// SubmittedTurn records one POST /v1/sessions/{id}/turns request.
type SubmittedTurn struct {
	SessionID      string
	Input          string
	IdempotencyKey string
	Turn           runtime.Turn
}

// NewFakeRuntime starts a fake runtime and registers cleanup.
func NewFakeRuntime(t *testing.T) *FakeRuntime {
	t.Helper()
	f := &FakeRuntime{
		Version:     runtime.RuntimeVersion{Version: "fake", SchemaVersion: 1},
		sessions:    make(map[string]*fakeSession),
		idempotency: make(map[string]runtime.Turn),
		turnStatus:  "running",
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /v1/version", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, f.Version)
	})
	mux.HandleFunc("POST /v1/sessions", f.handleCreateSession)
	mux.HandleFunc("GET /v1/sessions/{id}", f.handleGetSession)
	mux.HandleFunc("POST /v1/sessions/{id}/turns", f.handleSubmitTurn)
	mux.HandleFunc("GET /v1/sessions/{id}/messages", f.handleListMessages)
	mux.HandleFunc("POST /v1/sessions/{id}/cancel", f.handleCancel)
	mux.HandleFunc("/v1/", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusNotImplemented, map[string]any{
			"error": map[string]any{
				"code":      "not_implemented",
				"message":   r.Method + " " + r.URL.Path + " is not modelled yet",
				"retryable": false,
			},
		})
	})
	f.Server = httptest.NewServer(mux)
	t.Cleanup(f.Server.Close)
	return f
}

// URL returns the fake runtime base URL with no trailing slash.
func (f *FakeRuntime) URL() string { return f.Server.URL }

// SeedSession pre-populates a session (for simulating a source node).
func (f *FakeRuntime) SeedSession(id string, sess runtime.Session, msgs ...runtime.Message) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if sess.ID == "" {
		sess.ID = id
	}
	if sess.Status == "" {
		sess.Status = "running"
	}
	sort.SliceStable(msgs, func(i, j int) bool { return msgs[i].Seq < msgs[j].Seq })
	cp := append([]runtime.Message(nil), msgs...)
	f.sessions[id] = &fakeSession{session: sess, messages: cp}
}

// SetTurnStatus controls the status of turns created by SubmitTurn.
func (f *FakeRuntime) SetTurnStatus(status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.turnStatus = status
}

// SetFailCreateSession makes POST /v1/sessions return 500 until cleared.
func (f *FakeRuntime) SetFailCreateSession(fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failCreate = fail
}

// SetFailSubmitTurn makes POST /v1/sessions/{id}/turns return 500 until cleared.
func (f *FakeRuntime) SetFailSubmitTurn(fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failSubmit = fail
}

// Sessions returns the sessions created or seeded, ordered by id.
func (f *FakeRuntime) Sessions() []runtime.Session {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]runtime.Session, 0, len(f.sessions))
	for _, s := range f.sessions {
		out = append(out, s.session)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// SubmittedTurns returns a copy of all submitted turn requests.
func (f *FakeRuntime) SubmittedTurns() []SubmittedTurn {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]SubmittedTurn(nil), f.submitted...)
}

// CreateSessionRequests returns all session-create payloads received.
func (f *FakeRuntime) CreateSessionRequests() []runtime.CreateSessionRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]runtime.CreateSessionRequest(nil), f.createInputs...)
}

// CancelCalls returns how many POST /cancel calls the fake served.
func (f *FakeRuntime) CancelCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cancelCalls
}

func (f *FakeRuntime) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	var req runtime.CreateSessionRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request", "decode body: "+err.Error(), false)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failCreate {
		writeErr(w, http.StatusInternalServerError, "internal_error", "create session failed", true)
		return
	}
	if strings.TrimSpace(req.Provider) == "" || strings.TrimSpace(req.Model) == "" || strings.TrimSpace(req.Workspace) == "" {
		writeErr(w, http.StatusBadRequest, "invalid_request", "provider, model and workspace are required", false)
		return
	}
	f.seq++
	id := fmt.Sprintf("ses_%d", f.seq)
	sess := runtime.Session{
		ID:        id,
		Status:    "running",
		Provider:  req.Provider,
		Model:     req.Model,
		Workspace: req.Workspace,
		Metadata:  req.Metadata,
	}
	f.sessions[id] = &fakeSession{session: sess}
	f.createInputs = append(f.createInputs, req)
	writeJSON(w, http.StatusCreated, sess)
}

func (f *FakeRuntime) handleGetSession(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[id]
	if !ok {
		writeErr(w, http.StatusNotFound, "session_not_found", "session not found", false)
		return
	}
	writeJSON(w, http.StatusOK, s.session)
}

func (f *FakeRuntime) handleSubmitTurn(w http.ResponseWriter, r *http.Request) {
	sessionID := r.PathValue("id")
	var body struct {
		Input string `json:"input"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request", "decode body: "+err.Error(), false)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failSubmit {
		writeErr(w, http.StatusInternalServerError, "internal_error", "submit turn failed", true)
		return
	}
	s, ok := f.sessions[sessionID]
	if !ok {
		writeErr(w, http.StatusNotFound, "session_not_found", "session not found", false)
		return
	}
	if strings.TrimSpace(body.Input) == "" {
		writeErr(w, http.StatusBadRequest, "invalid_request", "input is required", false)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	idemSlot := sessionID + "|" + key
	if key != "" {
		if existing, ok := f.idempotency[idemSlot]; ok {
			f.submitted = append(f.submitted, SubmittedTurn{
				SessionID: sessionID, Input: body.Input, IdempotencyKey: key, Turn: existing,
			})
			writeJSON(w, http.StatusAccepted, existing)
			return
		}
	}
	f.seq++
	turn := runtime.Turn{
		ID:     fmt.Sprintf("trn_%d", f.seq),
		Seq:    int64(len(s.turns) + 1),
		Status: f.turnStatus,
	}
	s.turns = append(s.turns, turn)
	s.messages = append(s.messages, runtime.Message{
		ID:      fmt.Sprintf("msg_%d", f.seq),
		TurnID:  turn.ID,
		Seq:     int64(len(s.messages) + 1),
		Role:    "user",
		Content: body.Input,
	})
	if key != "" {
		f.idempotency[idemSlot] = turn
	}
	f.submitted = append(f.submitted, SubmittedTurn{
		SessionID: sessionID, Input: body.Input, IdempotencyKey: key, Turn: turn,
	})
	writeJSON(w, http.StatusAccepted, turn)
}

func (f *FakeRuntime) handleListMessages(w http.ResponseWriter, r *http.Request) {
	sessionID := r.PathValue("id")
	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[sessionID]
	if !ok {
		writeErr(w, http.StatusNotFound, "session_not_found", "session not found", false)
		return
	}
	out := make([]runtime.Message, 0)
	for _, m := range s.messages {
		if m.Seq <= afterSeq {
			continue
		}
		out = append(out, m)
		if len(out) >= limit {
			break
		}
	}
	var next int64
	if len(out) > 0 {
		next = out[len(out)-1].Seq + 1
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"messages":       out,
		"next_after_seq": next,
	})
}

func (f *FakeRuntime) handleCancel(w http.ResponseWriter, r *http.Request) {
	sessionID := r.PathValue("id")
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[sessionID]
	if !ok {
		writeErr(w, http.StatusNotFound, "session_not_found", "session not found", false)
		return
	}
	f.cancelCalls++
	for i := range s.turns {
		if s.turns[i].Status == "running" || s.turns[i].Status == "queued" {
			s.turns[i].Status = "cancelled"
		}
	}
	s.session.Status = "cancelled"
	writeJSON(w, http.StatusOK, map[string]int{"cancelled": len(s.turns)})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeErr(w http.ResponseWriter, status int, code, msg string, retryable bool) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"code":      code,
			"message":   msg,
			"retryable": retryable,
		},
	})
}
