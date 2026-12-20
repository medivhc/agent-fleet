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
	"sync/atomic"
	"testing"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/runtime"
)

// fakeIDSeq keeps runtime object ids unique across every fake runtime in a
// test process, matching a cluster where each session/turn id identifies one
// object globally (task_attempts enforces this with a UNIQUE constraint).
var fakeIDSeq atomic.Int64

// FakeRuntime is an in-memory httptest agent-runtime used by registry, results,
// migration and API tests. It models health/version plus the session, turn,
// message and cancel endpoints W-13 depends on.
const fakeEventRetention = 256

type FakeRuntime struct {
	Server  *httptest.Server
	Version runtime.RuntimeVersion

	mu                sync.Mutex
	sessions          map[string]*fakeSession
	idempotency       map[string]runtime.Turn // sessionID + "|" + Idempotency-Key
	turnStatus        string
	failCreate        bool
	failSubmit        bool
	sseUnsupported    bool
	ssePaused         bool
	sseConnections    int
	sseAfterIDs       []int64
	submitted         []SubmittedTurn
	cancelCalls       int
	failCancel        bool
	createInputs      []runtime.CreateSessionRequest
	usage             domain.Usage
	exportUnsupported bool
	importUnsupported bool
	failExport        bool
	failImport        bool
	exports           int
	imports           []string
	importIdem        map[string]string
	closed            bool
}

type fakeSession struct {
	session     runtime.Session
	turns       []runtime.Turn
	messages    []runtime.Message
	events      []runtime.Event
	nextEventID int64
	notify      chan struct{}
	streamDrop  chan struct{}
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
		importIdem:  make(map[string]string),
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
	mux.HandleFunc("POST /v1/sessions/import", f.handleImportSession)
	mux.HandleFunc("GET /v1/sessions/{id}", f.handleGetSession)
	mux.HandleFunc("GET /v1/sessions/{id}/export", f.handleExportSession)
	mux.HandleFunc("POST /v1/sessions/{id}/turns", f.handleSubmitTurn)
	mux.HandleFunc("GET /v1/sessions/{id}/turns", f.handleListTurns)
	mux.HandleFunc("GET /v1/sessions/{id}/turns/{turn_id}", f.handleGetTurn)
	mux.HandleFunc("GET /v1/sessions/{id}/messages", f.handleListMessages)
	mux.HandleFunc("POST /v1/sessions/{id}/cancel", f.handleCancel)
	mux.HandleFunc("POST /v1/sessions/{id}/complete", f.handleComplete)
	mux.HandleFunc("GET /v1/sessions/{id}/usage", f.handleUsage)
	mux.HandleFunc("GET /v1/sessions/{id}/events", f.handleEvents)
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
	t.Cleanup(f.Close)
	return f
}

// Close shuts down the fake runtime and terminates active SSE streams first
// so httptest.Server.Close cannot block on long-lived event subscriptions.
func (f *FakeRuntime) Close() {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return
	}
	f.closed = true
	for _, s := range f.sessions {
		if s.streamDrop != nil {
			close(s.streamDrop)
			s.streamDrop = make(chan struct{})
		}
		if s.notify != nil {
			close(s.notify)
			s.notify = make(chan struct{})
		}
	}
	f.mu.Unlock()
	f.Server.CloseClientConnections()
	f.Server.Close()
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
	f.sessions[id] = &fakeSession{
		session: sess, messages: cp,
		notify: make(chan struct{}), streamDrop: make(chan struct{}),
	}
}

// SetTurnStatus controls the status of turns created by SubmitTurn.
func (f *FakeRuntime) SetTurnStatus(status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.turnStatus = status
}

// SetUsage sets the usage reported for sessions created from now on. Tests use
// it to assert the usage recorded on a task/attempt matches the runtime.
func (f *FakeRuntime) SetUsage(u domain.Usage) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.usage = u
}

// SetSessionUsage overwrites the usage of one existing session.
func (f *FakeRuntime) SetSessionUsage(sessionID string, u domain.Usage) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s, ok := f.sessions[sessionID]; ok {
		s.session.Usage = u
	}
}

// CompleteTurn moves one turn to a terminal status and, when content is
// non-empty, appends the assistant message a runtime would produce. It returns
// false when the session or turn does not exist.
func (f *FakeRuntime) CompleteTurn(sessionID, turnID, status, finishReason, errorCode, errorMessage, content string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[sessionID]
	if !ok {
		return false
	}
	for i := range s.turns {
		if s.turns[i].ID != turnID {
			continue
		}
		s.turns[i].Status = status
		s.turns[i].FinishReason = finishReason
		s.turns[i].ErrorCode = errorCode
		s.turns[i].ErrorMessage = errorMessage
		if content != "" {
			id := fakeIDSeq.Add(1)
			s.messages = append(s.messages, runtime.Message{
				ID:      fmt.Sprintf("msg_%d", id),
				TurnID:  turnID,
				Seq:     int64(len(s.messages) + 1),
				Role:    "assistant",
				Content: content,
			})
		}
		s.session.Status = status
		f.emitLocked(s, "turn.finished", map[string]any{
			"turn_id": turnID, "status": status, "finish_reason": finishReason,
			"error_code": errorCode, "error_message": errorMessage,
		})
		return true
	}
	return false
}

// RemoveSession deletes one session (and its idempotency entries) so tests can
// simulate session_not_found on an otherwise healthy node.
func (f *FakeRuntime) RemoveSession(sessionID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s, ok := f.sessions[sessionID]; ok {
		f.dropStreamsLocked(s)
		if s.notify != nil {
			close(s.notify)
		}
	}
	delete(f.sessions, sessionID)
	prefix := sessionID + "|"
	for k := range f.idempotency {
		if strings.HasPrefix(k, prefix) {
			delete(f.idempotency, k)
		}
	}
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

// SetFailCancel makes POST /v1/sessions/{id}/cancel return 500 until cleared.
func (f *FakeRuntime) SetFailCancel(fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failCancel = fail
}

// SetExportUnsupported makes GET /v1/sessions/{id}/export return 501 so tests
// can exercise the "runtime has no physical migration" path.
func (f *FakeRuntime) SetExportUnsupported(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.exportUnsupported = v
}

// SetImportUnsupported makes POST /v1/sessions/import return 501.
func (f *FakeRuntime) SetImportUnsupported(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.importUnsupported = v
}

// SetFailExport makes GET /v1/sessions/{id}/export return 500 until cleared.
func (f *FakeRuntime) SetFailExport(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failExport = v
}

// SetFailImport makes POST /v1/sessions/import return 500 until cleared.
func (f *FakeRuntime) SetFailImport(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failImport = v
}

// ExportCalls returns how many successful export requests the fake served.
func (f *FakeRuntime) ExportCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.exports
}

// ImportedSessions returns the session ids created by import, in order.
func (f *FakeRuntime) ImportedSessions() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.imports...)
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

// Session returns a snapshot of one session when it exists.
func (f *FakeRuntime) Session(sessionID string) (runtime.Session, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[sessionID]
	if !ok {
		return runtime.Session{}, false
	}
	return s.session, true
}

// Messages returns the messages stored for one session in sequence order.
func (f *FakeRuntime) Messages(sessionID string) []runtime.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[sessionID]
	if !ok {
		return nil
	}
	return append([]runtime.Message(nil), s.messages...)
}

// CancelCalls returns how many POST /cancel calls the fake served.
func (f *FakeRuntime) CancelCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cancelCalls
}

// SetSSEUnsupported makes GET /events return 501 so tests can exercise the
// polling fallback path used by runtimes without SSE support.
func (f *FakeRuntime) SetSSEUnsupported(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sseUnsupported = v
}

// SetSSEPaused makes new GET /events connections return 503 while keeping
// existing event history. Tests use it to hold a client disconnected while
// more events than the retention window accumulate.
func (f *FakeRuntime) SetSSEPaused(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ssePaused = v
}

// SSEConnections returns how many GET /events requests were accepted or
// rejected (including unsupported/paused attempts).
func (f *FakeRuntime) SSEConnections() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sseConnections
}

// SSEAfterIDs returns the after_event_id of each GET /events request in order.
func (f *FakeRuntime) SSEAfterIDs() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.sseAfterIDs...)
}

// LastEventID returns the most recently assigned SSE event id for a session.
func (f *FakeRuntime) LastEventID(sessionID string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s, ok := f.sessions[sessionID]; ok {
		return s.nextEventID
	}
	return 0
}

// DropEventStreams closes active SSE responses for one session (or all
// sessions when sessionID is empty) without deleting session state. The next
// client subscription resumes from Last-Event-ID.
func (f *FakeRuntime) DropEventStreams(sessionID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if sessionID != "" {
		if s, ok := f.sessions[sessionID]; ok {
			f.dropStreamsLocked(s)
		}
		return
	}
	for _, s := range f.sessions {
		f.dropStreamsLocked(s)
	}
}

// PublishEvent appends one SSE event to a session's retained history and wakes
// live subscribers. It returns false when the session does not exist or data
// cannot be encoded.
func (f *FakeRuntime) PublishEvent(sessionID, eventType string, data any) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[sessionID]
	if !ok {
		return false
	}
	return f.emitLocked(s, eventType, data) != nil
}

func (f *FakeRuntime) dropStreamsLocked(s *fakeSession) {
	if s.streamDrop != nil {
		close(s.streamDrop)
	}
	s.streamDrop = make(chan struct{})
}

func (f *FakeRuntime) emitLocked(s *fakeSession, eventType string, data any) *runtime.Event {
	raw, err := json.Marshal(data)
	if err != nil {
		return nil
	}
	s.nextEventID++
	ev := runtime.Event{ID: s.nextEventID, Type: eventType, Data: raw}
	s.events = append(s.events, ev)
	if len(s.events) > fakeEventRetention {
		s.events = append([]runtime.Event(nil), s.events[len(s.events)-fakeEventRetention:]...)
	}
	if s.notify != nil {
		close(s.notify)
	}
	s.notify = make(chan struct{})
	return &ev
}

func eventsAfterLocked(s *fakeSession, after int64) ([]runtime.Event, bool) {
	truncated := len(s.events) > 0 && after < s.events[0].ID-1
	out := make([]runtime.Event, 0)
	for _, ev := range s.events {
		if ev.ID > after {
			out = append(out, ev)
		}
	}
	return out, truncated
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
	id := fmt.Sprintf("ses_%d", fakeIDSeq.Add(1))
	sess := runtime.Session{
		ID:        id,
		Status:    "running",
		Provider:  req.Provider,
		Model:     req.Model,
		Workspace: req.Workspace,
		Metadata:  req.Metadata,
		Usage:     f.usage,
	}
	f.sessions[id] = &fakeSession{
		session: sess,
		notify:  make(chan struct{}), streamDrop: make(chan struct{}),
	}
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

// handleExportSession models GET /v1/sessions/{id}/export (§10.3). The bundle
// is a snapshot of the fake session: session metadata, messages, turns, usage
// and a shared workspace reference.
func (f *FakeRuntime) handleExportSession(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.exportUnsupported {
		writeErr(w, http.StatusNotImplemented, "not_implemented", "session export is not implemented", false)
		return
	}
	s, ok := f.sessions[id]
	if !ok {
		writeErr(w, http.StatusNotFound, "session_not_found", "session not found", false)
		return
	}
	if f.failExport {
		writeErr(w, http.StatusInternalServerError, "internal_error", "export failed", true)
		return
	}
	f.exports++
	bundle := runtime.SessionBundle{
		Version:  runtime.SessionBundleVersion,
		Session:  s.session,
		Messages: append([]runtime.Message(nil), s.messages...),
		Turns:    append([]runtime.Turn(nil), s.turns...),
		Usage:    s.session.Usage,
		Workspace: runtime.WorkspaceBundle{
			Mode: "shared",
			Ref:  s.session.Workspace,
		},
	}
	if s.session.Metadata != nil {
		bundle.TaskID = s.session.Metadata["task_id"]
		bundle.SourceNode = s.session.Metadata["node_id"]
	}
	writeJSON(w, http.StatusOK, bundle)
}

// handleImportSession models POST /v1/sessions/import (§10.3): atomic create
// from a bundle, idempotent per Idempotency-Key, returning the new session id.
func (f *FakeRuntime) handleImportSession(w http.ResponseWriter, r *http.Request) {
	var bundle runtime.SessionBundle
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<20)).Decode(&bundle); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request", "decode body: "+err.Error(), false)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.importUnsupported {
		writeErr(w, http.StatusNotImplemented, "not_implemented", "session import is not implemented", false)
		return
	}
	if f.failImport {
		writeErr(w, http.StatusInternalServerError, "internal_error", "import failed", true)
		return
	}
	if bundle.Version < 1 {
		writeErr(w, http.StatusBadRequest, "invalid_request", "bundle version is required", false)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if key != "" {
		if id, ok := f.importIdem[key]; ok {
			writeJSON(w, http.StatusOK, map[string]string{"id": id})
			return
		}
	}
	id := fmt.Sprintf("ses_%d", fakeIDSeq.Add(1))
	sess := bundle.Session
	sess.ID = id
	sess.Status = "running"
	if sess.Usage.TotalTokens == 0 && bundle.Usage.TotalTokens != 0 {
		sess.Usage = bundle.Usage
	}
	if sess.Metadata == nil {
		sess.Metadata = map[string]string{}
	}
	sess.Metadata["imported_from"] = bundle.SourceNode
	fs := &fakeSession{
		session:    sess,
		messages:   append([]runtime.Message(nil), bundle.Messages...),
		turns:      append([]runtime.Turn(nil), bundle.Turns...),
		notify:     make(chan struct{}),
		streamDrop: make(chan struct{}),
	}
	f.sessions[id] = fs
	f.imports = append(f.imports, id)
	if key != "" {
		f.importIdem[key] = id
	}
	writeJSON(w, http.StatusCreated, map[string]string{"id": id})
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
	turnSeq := fakeIDSeq.Add(1)
	turn := runtime.Turn{
		ID:     fmt.Sprintf("trn_%d", turnSeq),
		Seq:    int64(len(s.turns) + 1),
		Status: f.turnStatus,
	}
	s.turns = append(s.turns, turn)
	s.messages = append(s.messages, runtime.Message{
		ID:      fmt.Sprintf("msg_%d", fakeIDSeq.Add(1)),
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
	f.emitLocked(s, "turn.started", map[string]any{
		"turn_id": turn.ID, "seq": turn.Seq, "status": turn.Status,
	})
	if turn.Status == "completed" || turn.Status == "failed" || turn.Status == "cancelled" || turn.Status == "interrupted" {
		f.emitLocked(s, "turn.finished", map[string]any{"turn_id": turn.ID, "status": turn.Status})
	}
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

func (f *FakeRuntime) handleListTurns(w http.ResponseWriter, r *http.Request) {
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
	out := make([]runtime.Turn, 0)
	for _, t := range s.turns {
		if t.Seq <= afterSeq {
			continue
		}
		out = append(out, t)
		if len(out) >= limit {
			break
		}
	}
	var next int64
	if len(out) > 0 {
		next = out[len(out)-1].Seq + 1
	}
	writeJSON(w, http.StatusOK, map[string]any{"turns": out, "next_after_seq": next})
}

func (f *FakeRuntime) handleGetTurn(w http.ResponseWriter, r *http.Request) {
	sessionID := r.PathValue("id")
	turnID := r.PathValue("turn_id")
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[sessionID]
	if !ok {
		writeErr(w, http.StatusNotFound, "session_not_found", "session not found", false)
		return
	}
	for _, t := range s.turns {
		if t.ID == turnID {
			writeJSON(w, http.StatusOK, t)
			return
		}
	}
	writeErr(w, http.StatusNotFound, "turn_not_found", "turn not found", false)
}

func (f *FakeRuntime) handleEvents(w http.ResponseWriter, r *http.Request) {
	sessionID := r.PathValue("id")
	after, _ := strconv.ParseInt(r.URL.Query().Get("after_event_id"), 10, 64)
	if raw := strings.TrimSpace(r.Header.Get("Last-Event-ID")); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			after = n
		}
	}
	f.mu.Lock()
	f.sseConnections++
	f.sseAfterIDs = append(f.sseAfterIDs, after)
	if f.sseUnsupported {
		f.mu.Unlock()
		writeErr(w, http.StatusNotImplemented, "not_implemented", "SSE events are disabled by the fake", false)
		return
	}
	if f.ssePaused {
		f.mu.Unlock()
		writeErr(w, http.StatusServiceUnavailable, "unavailable", "SSE streams are paused by the fake", true)
		return
	}
	s, ok := f.sessions[sessionID]
	if !ok {
		f.mu.Unlock()
		writeErr(w, http.StatusNotFound, "session_not_found", "session not found", false)
		return
	}
	replay, truncated := eventsAfterLocked(s, after)
	f.mu.Unlock()

	if truncated {
		w.Header().Set("X-SSE-Replay-Truncated", "true")
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	flush := func() {
		if flusher != nil {
			flusher.Flush()
		}
	}
	writeEvent := func(ev runtime.Event) {
		_, _ = fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.ID, ev.Type, ev.Data)
	}
	_, _ = fmt.Fprint(w, ": connected\n\n")
	cursor := after
	for _, ev := range replay {
		writeEvent(ev)
		cursor = ev.ID
	}
	flush()
	for {
		f.mu.Lock()
		cur, ok := f.sessions[sessionID]
		if !ok {
			f.mu.Unlock()
			return
		}
		newEvents, _ := eventsAfterLocked(cur, cursor)
		drop := cur.streamDrop
		notify := cur.notify
		f.mu.Unlock()
		for _, ev := range newEvents {
			writeEvent(ev)
			cursor = ev.ID
		}
		if len(newEvents) > 0 {
			flush()
		}
		select {
		case <-r.Context().Done():
			return
		case <-drop:
			return
		case <-notify:
		}
	}
}

func (f *FakeRuntime) handleUsage(w http.ResponseWriter, r *http.Request) {
	sessionID := r.PathValue("id")
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[sessionID]
	if !ok {
		writeErr(w, http.StatusNotFound, "session_not_found", "session not found", false)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"usage": s.session.Usage})
}

func (f *FakeRuntime) handleComplete(w http.ResponseWriter, r *http.Request) {
	sessionID := r.PathValue("id")
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[sessionID]
	if !ok {
		writeErr(w, http.StatusNotFound, "session_not_found", "session not found", false)
		return
	}
	s.session.Status = "completed"
	writeJSON(w, http.StatusOK, s.session)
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
	if f.failCancel {
		writeErr(w, http.StatusInternalServerError, "cancel_failed", "injected cancel failure", true)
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
