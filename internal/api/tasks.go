package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/medivhc/agent-fleet/internal/aggregate"
	"github.com/medivhc/agent-fleet/internal/domain"
)

const (
	maxTaskBody     = 1 << 20 // 1 MiB request body cap (§12.1)
	maxGoalBytes    = 256 << 10
	defaultTimeout  = 30 * time.Minute
	defaultAttempt  = 3
	defaultMaxInfra = domain.DefaultMaxInfraFailures
)

type createTaskRequest struct {
	Goal              string                   `json:"goal"`
	Acceptance        string                   `json:"acceptance"`
	To                string                   `json:"to,omitempty"` // platoon target hint (§12.8)
	ParentID          *string                  `json:"parent_id"`
	Capabilities      domain.CapabilityRequest `json:"capabilities"`
	Inputs            []domain.ArtifactRef     `json:"inputs,omitempty"`
	Priority          *int                     `json:"priority"`
	MaxAttempts       *int                     `json:"max_attempts"`
	MaxInfraFailures  *int                     `json:"max_infra_failures"`
	MinRuntimeVersion string                   `json:"min_runtime_version"`
	Timeout           string                   `json:"timeout"`
	Deadline          *time.Time               `json:"deadline,omitempty"`
	ResultFormat      string                   `json:"result_format"`
	Aggregation       string                   `json:"aggregation"`
	Metadata          map[string]string        `json:"metadata"`
}

type taskCreatedResponse struct {
	ID        string            `json:"id"`
	State     domain.TaskState  `json:"state"`
	Issuer    string            `json:"issuer"`
	CreatedAt time.Time         `json:"created_at"`
	Links     map[string]string `json:"links"`
}

type taskView struct {
	ID                string                   `json:"id"`
	ParentID          *string                  `json:"parent_id,omitempty"`
	RootID            string                   `json:"root_id"`
	Issuer            string                   `json:"issuer"`
	Source            string                   `json:"source"`
	Goal              string                   `json:"goal"`
	Acceptance        string                   `json:"acceptance,omitempty"`
	Capabilities      domain.CapabilityRequest `json:"capabilities"`
	Inputs            []domain.ArtifactRef     `json:"inputs,omitempty"`
	Priority          int                      `json:"priority"`
	State             domain.TaskState         `json:"state"`
	StateReason       string                   `json:"state_reason,omitempty"`
	Attempts          int                      `json:"attempts"`
	MaxAttempts       int                      `json:"max_attempts"`
	InfraFailures     int                      `json:"infra_failures"`
	MaxInfraFailures  int                      `json:"max_infra_failures"`
	MinRuntimeVersion string                   `json:"min_runtime_version,omitempty"`
	TimeoutMS         int64                    `json:"timeout_ms,omitempty"`
	ResultFormat      string                   `json:"result_format"`
	Aggregation       string                   `json:"aggregation"`
	AssignedNode      *string                  `json:"assigned_node,omitempty"`
	RuntimeSessionID  string                   `json:"runtime_session_id,omitempty"`
	RuntimeTurnID     string                   `json:"runtime_turn_id,omitempty"`
	Result            *domain.TaskResult       `json:"result,omitempty"`
	UsageTotal        domain.Usage             `json:"usage_total"`
	UsageWinning      domain.Usage             `json:"usage_winning"`
	LastError         *domain.TaskError        `json:"last_error,omitempty"`
	Deadline          *time.Time               `json:"deadline,omitempty"`
	NextAttemptAt     *time.Time               `json:"next_attempt_at,omitempty"`
	Metadata          map[string]string        `json:"metadata,omitempty"`
	CreatedAt         time.Time                `json:"created_at"`
	UpdatedAt         time.Time                `json:"updated_at"`
	StartedAt         *time.Time               `json:"started_at,omitempty"`
	FinishedAt        *time.Time               `json:"finished_at,omitempty"`
	Version           int64                    `json:"version"`
}

type attemptView struct {
	ID               string              `json:"id"`
	TaskID           string              `json:"task_id"`
	Number           int                 `json:"attempt_no"`
	NodeID           string              `json:"node_id"`
	State            domain.AttemptState `json:"state"`
	RuntimeSessionID string              `json:"runtime_session_id,omitempty"`
	RuntimeTurnID    string              `json:"runtime_turn_id,omitempty"`
	DispatchAt       *time.Time          `json:"dispatch_at,omitempty"`
	StartedAt        *time.Time          `json:"started_at,omitempty"`
	FinishedAt       *time.Time          `json:"finished_at,omitempty"`
	Result           *domain.TaskResult  `json:"result,omitempty"`
	Error            *domain.TaskError   `json:"error,omitempty"`
	Usage            domain.Usage        `json:"usage"`
	CreatedAt        time.Time           `json:"created_at"`
	UpdatedAt        time.Time           `json:"updated_at"`
}

type listTasksResponse struct {
	Tasks     []taskView `json:"tasks"`
	NextAfter string     `json:"next_after,omitempty"`
}

type taskDetailResponse struct {
	Task              taskView             `json:"task"`
	Attempts          []attemptView        `json:"attempts"`
	Children          []domain.ChildResult `json:"children,omitempty"`
	ChildrenTruncated bool                 `json:"children_truncated,omitempty"`
}

func (s *Server) handleCreateTask(w http.ResponseWriter, r *http.Request) {
	if s.deps.Store == nil || s.deps.IDs == nil {
		writeError(w, http.StatusServiceUnavailable, "task_service_unavailable",
			"task persistence is not configured", true)
		return
	}

	raw, err := io.ReadAll(io.LimitReader(r.Body, maxTaskBody+1))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "read body: "+err.Error(), false)
		return
	}
	if len(raw) > maxTaskBody {
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 1 MiB", false)
		return
	}

	var req createTaskRequest
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "decode body: "+err.Error(), false)
		return
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid_request", "body must contain exactly one JSON object", false)
		return
	}

	goal := strings.TrimSpace(req.Goal)
	if goal == "" {
		writeError(w, http.StatusBadRequest, "invalid_request", "goal is required", false)
		return
	}
	if len(req.Goal)+len(req.Acceptance) > maxGoalBytes {
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "goal + acceptance exceeds 256 KiB", false)
		return
	}

	inputs, err := domain.NormalizeInputArtifacts(req.Inputs)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error(), false)
		return
	}
	minRuntimeVersion, err := domain.NormalizeMinRuntimeVersion(req.MinRuntimeVersion)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error(), false)
		return
	}

	priority := 0
	if req.Priority != nil {
		priority = *req.Priority
	}
	if priority < -10 || priority > 10 {
		writeError(w, http.StatusBadRequest, "invalid_request", "priority must be within [-10,10]", false)
		return
	}
	maxAttempts := defaultAttempt
	if req.MaxAttempts != nil {
		maxAttempts = *req.MaxAttempts
	}
	if maxAttempts < 1 {
		writeError(w, http.StatusBadRequest, "invalid_request", "max_attempts must be >= 1", false)
		return
	}
	maxInfraFailures := defaultMaxInfra
	if req.MaxInfraFailures != nil {
		maxInfraFailures = *req.MaxInfraFailures
	}
	if maxInfraFailures < 1 {
		writeError(w, http.StatusBadRequest, "invalid_request", "max_infra_failures must be >= 1", false)
		return
	}
	timeout := defaultTimeout
	if req.Timeout != "" {
		timeout, err = time.ParseDuration(req.Timeout)
		if err != nil || timeout <= 0 {
			writeError(w, http.StatusBadRequest, "invalid_request", "timeout must be a positive Go duration", false)
			return
		}
	}
	resultFormat := req.ResultFormat
	if resultFormat == "" {
		resultFormat = "text"
	}
	if resultFormat != "text" && resultFormat != "json" {
		writeError(w, http.StatusBadRequest, "invalid_request", "result_format must be text or json", false)
		return
	}
	aggregation := req.Aggregation
	if aggregation == "" {
		aggregation = "none"
	}
	switch aggregation {
	case "none", "all_success", "any_success", "quorum":
	default:
		writeError(w, http.StatusBadRequest, "invalid_request", "unsupported aggregation policy", false)
		return
	}

	now := time.Now().UTC()
	if s.deps.Clock != nil {
		now = s.deps.Clock.Now()
	}
	var deadline *time.Time
	if req.Deadline != nil {
		d := req.Deadline.UTC()
		deadline = &d
	}

	parentID := req.ParentID
	if parentID != nil && *parentID == "" {
		parentID = nil
	}
	var rootID domain.TaskID
	if parentID != nil {
		parent, err := s.deps.Store.GetTask(r.Context(), domain.TaskID(*parentID))
		if errors.Is(err, domain.ErrNotFound) {
			writeError(w, http.StatusBadRequest, "parent_not_found", "parent task not found", false)
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
			return
		}
		rootID = parent.RootID
	}

	issuer := strings.TrimSpace(r.Header.Get("X-Fleet-Issuer"))
	if issuer == "" {
		issuer = "api"
	}
	// A task submitted by platoon is tagged source=platoon so the platoon
	// facade and later routing/audit can distinguish it from generic API
	// traffic (§12.8).
	source := "api"
	if strings.EqualFold(issuer, "platoon") {
		source = "platoon"
	}
	to := strings.TrimSpace(req.To)
	if len(to) > 1024 {
		writeError(w, http.StatusBadRequest, "invalid_request", "to must be <= 1024 bytes", false)
		return
	}
	metadata := make(map[string]string, len(req.Metadata))
	for k, v := range req.Metadata {
		if k == "issuer" {
			continue // issuer comes from the trusted header, never the body
		}
		metadata[k] = v
	}
	if to != "" {
		metadata["platoon_to"] = to
	}

	task := domain.Task{
		ID:                domain.TaskID(s.deps.IDs.New(domain.PrefixTask)),
		ParentID:          toTaskID(parentID),
		Issuer:            issuer,
		Source:            source,
		Goal:              req.Goal,
		Acceptance:        req.Acceptance,
		Capabilities:      req.Capabilities,
		Inputs:            inputs,
		Priority:          priority,
		State:             domain.TaskQueued,
		MaxAttempts:       maxAttempts,
		MaxInfraFailures:  maxInfraFailures,
		MinRuntimeVersion: minRuntimeVersion,
		Timeout:           timeout,
		Deadline:          deadline,
		ResultFormat:      resultFormat,
		Aggregation:       aggregation,
		Metadata:          metadata,
		CreatedAt:         now,
		UpdatedAt:         now,
		Version:           1,
	}
	task.RootID = task.ID
	if rootID != "" {
		task.RootID = rootID
	}

	rec := domain.IdempotencyRecord{}
	if key := strings.TrimSpace(r.Header.Get("Idempotency-Key")); key != "" {
		sum := sha256.Sum256(raw)
		rec = domain.IdempotencyRecord{
			Scope:       "POST /v1/tasks:" + issuer,
			Key:         key,
			RequestHash: fmt.Sprintf("%x", sum),
			Status:      http.StatusCreated,
			CreatedAt:   now,
			ExpiresAt:   now.Add(24 * time.Hour),
		}
	}

	var (
		created domain.Task
		isNew   bool
	)
	if s.deps.MaxQueue > 0 {
		created, isNew, err = s.deps.Store.CreateTaskWithQueueLimit(r.Context(), task, rec, s.deps.MaxQueue)
	} else {
		created, isNew, err = s.deps.Store.CreateTask(r.Context(), task, rec)
	}
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrIdempotencyConflict):
			writeError(w, http.StatusConflict, "idempotency_conflict",
				"Idempotency-Key was reused with a different request body", false)
		case errors.Is(err, domain.ErrQueueFull):
			w.Header().Set("Retry-After", "5")
			writeError(w, http.StatusServiceUnavailable, "queue_full", "task queue is full", true)
		default:
			writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		}
		return
	}

	status := http.StatusCreated
	if !isNew {
		status = http.StatusOK
	}
	if isNew {
		taskID := created.ID
		s.recordAudit(r, "task.create", &taskID, nil, map[string]any{
			"source":           created.Source,
			"goal_bytes":       len(req.Goal),
			"acceptance_bytes": len(req.Acceptance),
			"goal_sha256":      fmt.Sprintf("%x", sha256.Sum256([]byte(req.Goal))),
		})
		if s.deps.Scheduler != nil {
			_ = s.deps.Scheduler.Enqueue(r.Context(), created.ID)
		}
	}
	writeJSON(w, status, taskCreatedResponse{
		ID:        string(created.ID),
		State:     created.State,
		Issuer:    created.Issuer,
		CreatedAt: created.CreatedAt,
		Links: map[string]string{
			"self":     "/v1/tasks/" + string(created.ID),
			"events":   "/v1/tasks/" + string(created.ID) + "/events",
			"attempts": "/v1/tasks/" + string(created.ID) + "/attempts",
		},
	})
}

func (s *Server) handleListTasks(w http.ResponseWriter, r *http.Request) {
	if s.deps.Store == nil {
		writeError(w, http.StatusServiceUnavailable, "task_service_unavailable",
			"task persistence is not configured", true)
		return
	}
	q := r.URL.Query()
	filter := domain.TaskFilter{
		Issuer: q.Get("issuer"),
		After:  q.Get("after"),
	}
	if raw := q.Get("state"); raw != "" {
		if !validTaskState(domain.TaskState(raw)) {
			writeError(w, http.StatusBadRequest, "invalid_request", "unknown task state "+raw, false)
			return
		}
		filter.State = domain.TaskState(raw)
	}
	if pid := q.Get("parent_id"); pid != "" {
		id := domain.TaskID(pid)
		filter.ParentID = &id
	}
	limit, err := parseLimit(q.Get("limit"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error(), false)
		return
	}
	filter.Limit = limit

	tasks, next, err := s.deps.Store.ListTasks(r.Context(), filter)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			writeError(w, http.StatusBadRequest, "invalid_cursor", "after task not found", false)
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	views := make([]taskView, 0, len(tasks))
	for _, t := range tasks {
		views = append(views, newTaskView(t))
	}
	writeJSON(w, http.StatusOK, listTasksResponse{Tasks: views, NextAfter: next})
}

func (s *Server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	if s.deps.Store == nil {
		writeError(w, http.StatusServiceUnavailable, "task_service_unavailable",
			"task persistence is not configured", true)
		return
	}
	if isPlatoonRequest(r) {
		s.handlePlatoonTaskSnapshot(w, r)
		return
	}
	id := domain.TaskID(r.PathValue("id"))
	t, err := s.deps.Store.GetTask(r.Context(), id)
	if errors.Is(err, domain.ErrNotFound) {
		writeError(w, http.StatusNotFound, "task_not_found", "task not found", false)
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	attempts, err := s.deps.Store.ListAttempts(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	children, truncated, err := s.childSummaries(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	writeJSON(w, http.StatusOK, taskDetailResponse{
		Task:              newTaskView(t),
		Attempts:          newAttemptViews(attempts),
		Children:          children,
		ChildrenTruncated: truncated,
	})
}

// maxDetailChildren bounds the direct-children summary carried by
// GET /v1/tasks/{id} (§12.4). The full child list stays available through
// GET /v1/tasks?parent_id=..., so the detail response never grows with the
// size of a fan-out tree.
const maxDetailChildren = 200

// childSummaries loads the direct children of a task and projects them through
// the §9.5 summary shape. truncated reports that more children exist than the
// detail response carries.
func (s *Server) childSummaries(ctx context.Context, parent domain.TaskID) ([]domain.ChildResult, bool, error) {
	children := make([]domain.Task, 0, 8)
	after := ""
	for {
		page, next, err := s.deps.Store.ListTasks(ctx, domain.TaskFilter{
			ParentID: &parent, Limit: 200, After: after,
		})
		if err != nil {
			return nil, false, err
		}
		for _, c := range page {
			if len(children) >= maxDetailChildren {
				return aggregate.SummarizeChildren(children), true, nil
			}
			children = append(children, c)
		}
		if next == "" {
			return aggregate.SummarizeChildren(children), false, nil
		}
		after = next
	}
}

func (s *Server) handleListAttempts(w http.ResponseWriter, r *http.Request) {
	if s.deps.Store == nil {
		writeError(w, http.StatusServiceUnavailable, "task_service_unavailable",
			"task persistence is not configured", true)
		return
	}
	id := domain.TaskID(r.PathValue("id"))
	if _, err := s.deps.Store.GetTask(r.Context(), id); errors.Is(err, domain.ErrNotFound) {
		writeError(w, http.StatusNotFound, "task_not_found", "task not found", false)
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	attempts, err := s.deps.Store.ListAttempts(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"attempts": newAttemptViews(attempts)})
}

func (s *Server) handleTaskEvents(w http.ResponseWriter, r *http.Request) {
	if s.deps.Store == nil {
		writeError(w, http.StatusServiceUnavailable, "task_service_unavailable",
			"task persistence is not configured", true)
		return
	}
	id := domain.TaskID(r.PathValue("id"))
	if _, err := s.deps.Store.GetTask(r.Context(), id); errors.Is(err, domain.ErrNotFound) {
		writeError(w, http.StatusNotFound, "task_not_found", "task not found", false)
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}

	after, err := parseEventCursor(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error(), false)
		return
	}

	// §12.5: if retention already removed events after the requested cursor,
	// tell the client to rebuild from GET /v1/tasks/{id} (W-34).
	pruned, err := s.deps.Store.TaskEventPrunedThroughSeq(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "internal_error", "streaming unsupported", true)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	if pruned > after {
		w.Header().Set("X-Fleet-Replay-Truncated", "true")
	}
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	cursor := after
	poll := time.NewTicker(time.Second)
	defer poll.Stop()
	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()

	for {
		events, last, err := s.deps.Store.ListTaskEvents(r.Context(), id, cursor, 200)
		if err != nil {
			return
		}
		cursor = last
		for _, e := range events {
			payload := string(e.Payload)
			if payload == "" {
				payload = "{}"
			}
			if _, err := fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", e.Seq, e.Type, payload); err != nil {
				return
			}
		}
		if len(events) > 0 {
			flusher.Flush()
		}

		t, err := s.deps.Store.GetTask(r.Context(), id)
		if err != nil {
			return
		}
		if sseTerminal(t.State) && len(events) < 200 {
			return
		}

		select {
		case <-r.Context().Done():
			return
		case <-poll.C:
		case <-keepalive.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (s *Server) handleCancelTask(w http.ResponseWriter, r *http.Request) {
	if s.deps.Store == nil {
		writeError(w, http.StatusServiceUnavailable, "task_service_unavailable",
			"task persistence is not configured", true)
		return
	}
	id := domain.TaskID(r.PathValue("id"))
	var (
		n   int
		err error
	)
	if s.deps.Scheduler != nil {
		n, err = s.deps.Scheduler.Cancel(r.Context(), id)
	} else {
		n, err = s.deps.Store.CancelTask(r.Context(), id, requestActor(r))
	}
	if errors.Is(err, domain.ErrNotFound) {
		writeError(w, http.StatusNotFound, "task_not_found", "task not found", false)
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	s.recordAudit(r, "task.cancel", &id, nil, map[string]any{"cancelled_tasks": n})
	status := http.StatusOK
	if n > 0 {
		status = http.StatusAccepted
	}
	writeJSON(w, status, map[string]int{"cancelled_tasks": n})
}

func (s *Server) handleRetryTask(w http.ResponseWriter, r *http.Request) {
	if s.deps.Store == nil {
		writeError(w, http.StatusServiceUnavailable, "task_service_unavailable",
			"task persistence is not configured", true)
		return
	}
	id := domain.TaskID(r.PathValue("id"))
	var (
		t   domain.Task
		err error
	)
	if s.deps.Scheduler != nil {
		if err = s.deps.Scheduler.Retry(r.Context(), id); err == nil {
			t, err = s.deps.Store.GetTask(r.Context(), id)
		}
	} else {
		t, err = s.deps.Store.RetryTask(r.Context(), id, requestActor(r))
	}
	switch {
	case errors.Is(err, domain.ErrNotFound):
		writeError(w, http.StatusNotFound, "task_not_found", "task not found", false)
		return
	case errors.Is(err, domain.ErrInvalidTransition):
		writeError(w, http.StatusConflict, "invalid_transition",
			"only failed or awaiting_human tasks can be retried", false)
		return
	case err != nil:
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	s.recordAudit(r, "task.retry", &id, nil, map[string]any{"state": string(t.State)})
	writeJSON(w, http.StatusAccepted, map[string]any{
		"id":    string(t.ID),
		"state": t.State,
		"links": map[string]string{
			"self":   "/v1/tasks/" + string(t.ID),
			"events": "/v1/tasks/" + string(t.ID) + "/events",
		},
	})
}

func parseEventCursor(r *http.Request) (int64, error) {
	raw := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	if raw == "" {
		raw = strings.TrimSpace(r.URL.Query().Get("after"))
	}
	if raw == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("Last-Event-ID must be a non-negative integer")
	}
	return n, nil
}

func sseTerminal(s domain.TaskState) bool {
	switch s {
	case domain.TaskSucceeded, domain.TaskFailed, domain.TaskCancelled:
		return true
	default:
		return false
	}
}

func requestActor(r *http.Request) string {
	if v := strings.TrimSpace(r.Header.Get("X-Fleet-Issuer")); v != "" {
		return v
	}
	return "api"
}

func newTaskView(t domain.Task) taskView {
	v := taskView{
		ID:                string(t.ID),
		RootID:            string(t.RootID),
		Issuer:            t.Issuer,
		Source:            t.Source,
		Goal:              t.Goal,
		Acceptance:        t.Acceptance,
		Capabilities:      t.Capabilities,
		Inputs:            t.Inputs,
		Priority:          t.Priority,
		State:             t.State,
		StateReason:       t.StateReason,
		Attempts:          t.Attempts,
		MaxAttempts:       t.MaxAttempts,
		InfraFailures:     t.InfraFailures,
		MaxInfraFailures:  t.MaxInfraFailures,
		MinRuntimeVersion: t.MinRuntimeVersion,
		ResultFormat:      t.ResultFormat,
		Aggregation:       t.Aggregation,
		RuntimeSessionID:  t.RuntimeSessionID,
		RuntimeTurnID:     t.RuntimeTurnID,
		Result:            t.Result,
		UsageTotal:        t.UsageTotal,
		UsageWinning:      t.UsageWinning,
		LastError:         t.LastError,
		Deadline:          t.Deadline,
		NextAttemptAt:     t.NextAttemptAt,
		Metadata:          t.Metadata,
		CreatedAt:         t.CreatedAt,
		UpdatedAt:         t.UpdatedAt,
		StartedAt:         t.StartedAt,
		FinishedAt:        t.FinishedAt,
		Version:           t.Version,
	}
	if t.Timeout > 0 {
		v.TimeoutMS = t.Timeout.Milliseconds()
	}
	if t.ParentID != nil {
		s := string(*t.ParentID)
		v.ParentID = &s
	}
	if t.AssignedNode != nil {
		s := string(*t.AssignedNode)
		v.AssignedNode = &s
	}
	return v
}

func newAttemptViews(attempts []domain.Attempt) []attemptView {
	out := make([]attemptView, 0, len(attempts))
	for _, a := range attempts {
		out = append(out, attemptView{
			ID:               string(a.ID),
			TaskID:           string(a.TaskID),
			Number:           a.Number,
			NodeID:           string(a.NodeID),
			State:            a.State,
			RuntimeSessionID: a.RuntimeSessionID,
			RuntimeTurnID:    a.RuntimeTurnID,
			DispatchAt:       a.DispatchAt,
			StartedAt:        a.StartedAt,
			FinishedAt:       a.FinishedAt,
			Result:           a.Result,
			Error:            a.Error,
			Usage:            a.Usage,
			CreatedAt:        a.CreatedAt,
			UpdatedAt:        a.UpdatedAt,
		})
	}
	return out
}

func parseLimit(raw string) (int, error) {
	if raw == "" {
		return 50, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("limit must be a positive integer")
	}
	if n > 200 {
		n = 200
	}
	return n, nil
}

func validTaskState(s domain.TaskState) bool {
	switch s {
	case domain.TaskQueued, domain.TaskScheduled, domain.TaskDispatching,
		domain.TaskRunning, domain.TaskAggregating, domain.TaskRetryWait,
		domain.TaskSucceeded, domain.TaskFailed, domain.TaskCancelled,
		domain.TaskAwaitingHuman:
		return true
	default:
		return false
	}
}

func toTaskID(s *string) *domain.TaskID {
	if s == nil {
		return nil
	}
	id := domain.TaskID(*s)
	return &id
}
