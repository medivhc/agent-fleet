package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/api"
	"github.com/medivhc/agent-fleet/internal/audit"
	"github.com/medivhc/agent-fleet/internal/clock"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/id"
	"github.com/medivhc/agent-fleet/internal/migration"
	"github.com/medivhc/agent-fleet/internal/obs"
	"github.com/medivhc/agent-fleet/internal/registry"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/routing"
	"github.com/medivhc/agent-fleet/internal/runtime"
	"github.com/medivhc/agent-fleet/internal/runtime/agentruntime"
	"github.com/medivhc/agent-fleet/internal/scheduler"
	"github.com/medivhc/agent-fleet/internal/store"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// runtimeFactory builds a real agent-runtime HTTP client per node so e2e
// exercises the production wire client against the fake runtime servers.
type runtimeFactory struct {
	runtimes map[domain.NodeID]*testutil.FakeRuntime
}

func (f runtimeFactory) ForNode(_ context.Context, n domain.Node) (runtime.RuntimeClient, error) {
	base := n.Endpoint
	if rt, ok := f.runtimes[n.ID]; ok {
		base = rt.URL()
	}
	return agentruntime.New(agentruntime.Options{
		BaseURL:    base,
		HTTPClient: &http.Client{Timeout: 3 * time.Second},
	})
}

type envOptions struct {
	dbPath                 string
	reconcile              time.Duration
	poll                   time.Duration
	retryBase              time.Duration
	start                  bool
	nodeMut                map[domain.NodeID]func(*registry.NodeSpec)
	nodeWeights            map[domain.NodeID]float64
	autoMigrateBackoff     time.Duration
	autoMigrateMaxFailures int
	sseSilence             time.Duration
	fallbackPoll           time.Duration
	progressThrottle       time.Duration
	waitTimeout            time.Duration
	issuerMaxRunning       int
	priorityAging          time.Duration
	extraNodes             []registry.NodeSpec
	wrapDispatcher         func(*store.DB, *results.Service, *scheduler.HTTPDispatcher) scheduler.Dispatcher
	metrics                obs.Metrics
}

type env struct {
	t           *testing.T
	db          *store.DB
	dbPath      string
	audit       audit.Recorder
	reg         registry.Registry
	res         *results.Service
	dispatcher  *scheduler.HTTPDispatcher
	sched       scheduler.Service
	srv         *httptest.Server
	runtimes    map[domain.NodeID]*testutil.FakeRuntime
	factory     runtimeFactory
	waitTimeout time.Duration
	closed      bool
}

func newEnv(t *testing.T, runtimes map[domain.NodeID]*testutil.FakeRuntime, mut ...func(*envOptions)) *env {
	t.Helper()
	opts := envOptions{
		reconcile:   15 * time.Millisecond,
		poll:        5 * time.Millisecond,
		retryBase:   2 * time.Millisecond,
		start:       true,
		waitTimeout: 5 * time.Second,
	}
	for _, fn := range mut {
		fn(&opts)
	}
	if opts.waitTimeout <= 0 {
		opts.waitTimeout = 5 * time.Second
	}
	if opts.dbPath == "" {
		opts.dbPath = filepath.Join(t.TempDir(), "agent.db")
	}
	ctx := context.Background()
	db, err := store.Open(ctx, opts.dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	if err := db.Migrate(ctx); err != nil {
		_ = db.Close()
		t.Fatalf("Migrate: %v", err)
	}
	auditRec := audit.New(db, clock.System{})
	reg := registry.New(registry.Deps{Store: db, Audit: auditRec, Clock: clock.System{}, Metrics: opts.metrics})
	factory := runtimeFactory{runtimes: runtimes}

	ids := make([]string, 0, len(runtimes))
	for nid := range runtimes {
		ids = append(ids, string(nid))
	}
	sort.Strings(ids)
	for _, rawID := range ids {
		nid := domain.NodeID(rawID)
		caps := map[string]string{
			"os": "linux", "arch": "amd64", "models": "gpt-test",
			"tools": "read_file,write_file,run_tests", "zone": "lan",
		}
		weight := 1.0
		if w, ok := opts.nodeWeights[nid]; ok {
			weight = w
		}
		spec := registry.NodeSpec{
			ID:            rawID,
			Endpoint:      runtimes[nid].URL(),
			MaxConcurrent: 4,
			Weight:        weight,
			Capabilities:  caps,
			Labels:        map[string]string{},
		}
		if fn := opts.nodeMut[nid]; fn != nil {
			fn(&spec)
		}
		if _, err := reg.Register(ctx, spec); err != nil {
			_ = db.Close()
			t.Fatalf("register %s: %v", nid, err)
		}
		if err := reg.Heartbeat(ctx, domain.Heartbeat{
			NodeID: nid, Status: domain.NodeHealthy, At: time.Now().UTC(),
		}); err != nil {
			_ = db.Close()
			t.Fatalf("heartbeat %s: %v", nid, err)
		}
	}
	for _, spec := range opts.extraNodes {
		if _, err := reg.Register(ctx, spec); err != nil {
			_ = db.Close()
			t.Fatalf("register extra node %s: %v", spec.ID, err)
		}
		if !domain.IsVirtualNodeEndpoint(spec.Endpoint) {
			if err := reg.Heartbeat(ctx, domain.Heartbeat{
				NodeID: domain.NodeID(spec.ID), Status: domain.NodeHealthy, At: time.Now().UTC(),
			}); err != nil {
				_ = db.Close()
				t.Fatalf("heartbeat extra node %s: %v", spec.ID, err)
			}
		}
	}

	resSvc := results.New(results.Deps{
		Store:       db,
		Clock:       clock.System{},
		BaseBackoff: opts.retryBase,
		MaxBackoff:  10 * time.Millisecond,
		Jitter:      0,
	})
	disp := scheduler.NewHTTPDispatcher(scheduler.DispatcherDeps{
		Store: db, Results: resSvc, Runtime: factory,
		Clock: clock.System{}, IDs: id.New(), PollInterval: 3 * time.Millisecond,
		SSESilenceTimeout: opts.sseSilence, FallbackPollInterval: opts.fallbackPoll,
		ProgressThrottle: opts.progressThrottle,
	})
	var activeDispatcher scheduler.Dispatcher = disp
	if opts.wrapDispatcher != nil {
		activeDispatcher = opts.wrapDispatcher(db, resSvc, disp)
	}
	migrator := migration.New(db, factory, migration.Options{Clock: clock.System{}, IDs: id.New()})
	sched := scheduler.New(scheduler.Deps{
		Store: db, Registry: reg, Router: routing.New(routing.Options{}),
		Dispatcher: activeDispatcher, Results: resSvc, Runtime: factory, Migrator: migrator, Audit: auditRec,
		Clock: clock.System{}, IDs: id.New(), Metrics: opts.metrics,
		Options: scheduler.Options{
			MaxRunningTasks:        16,
			IssuerMaxRunning:       opts.issuerMaxRunning,
			DispatchWorkers:        8,
			PriorityAgingAfter:     opts.priorityAging,
			DefaultMaxAttempts:     3,
			LeaseTTL:               2 * time.Second,
			PollInterval:           opts.poll,
			ReconcileInterval:      opts.reconcile,
			AutoMigrateBackoff:     opts.autoMigrateBackoff,
			AutoMigrateMaxFailures: opts.autoMigrateMaxFailures,
		},
	})
	handler := api.New(api.Deps{
		Store: db, Scheduler: sched, Registry: reg, Results: resSvc, Migrator: migrator,
		Audit: auditRec, Clock: clock.System{}, IDs: id.New(), Version: "e2e",
		Metrics: opts.metrics,
	}).Handler()
	srv := httptest.NewServer(handler)

	e := &env{
		t: t, db: db, dbPath: opts.dbPath, audit: auditRec, reg: reg, res: resSvc,
		dispatcher: disp, sched: sched, srv: srv, runtimes: runtimes, factory: factory,
		waitTimeout: opts.waitTimeout,
	}
	t.Cleanup(e.close)
	if opts.start {
		if err := sched.Start(context.Background()); err != nil {
			e.close()
			t.Fatalf("scheduler.Start: %v", err)
		}
	}
	return e
}

func (e *env) close() {
	if e.closed {
		return
	}
	e.closed = true
	if e.srv != nil {
		e.srv.Close()
	}
	if e.sched != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = e.sched.Stop(ctx)
		cancel()
	}
	if e.db != nil {
		_ = e.db.Close()
	}
}

func (e *env) do(method, path, body string, headers map[string]string) (int, []byte) {
	e.t.Helper()
	var reader io.Reader
	if body != "" {
		reader = bytes.NewBufferString(body)
	}
	req, err := http.NewRequest(method, e.srv.URL+path, reader)
	if err != nil {
		e.t.Fatalf("new request: %v", err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		e.t.Fatalf("read %s %s: %v", method, path, err)
	}
	return resp.StatusCode, raw
}

type createdTask struct {
	ID     string `json:"id"`
	State  string `json:"state"`
	Issuer string `json:"issuer"`
}

func (e *env) postTask(body string, headers map[string]string) (int, createdTask) {
	e.t.Helper()
	status, raw := e.do(http.MethodPost, "/v1/tasks", body, headers)
	var out createdTask
	if status == http.StatusCreated || status == http.StatusOK {
		if err := json.Unmarshal(raw, &out); err != nil {
			e.t.Fatalf("decode create task %q: %v", raw, err)
		}
	}
	return status, out
}

func (e *env) createTaskOK(body string, headers map[string]string) string {
	e.t.Helper()
	status, out := e.postTask(body, headers)
	if status != http.StatusCreated {
		e.t.Fatalf("create task status = %d, want 201", status)
	}
	if out.ID == "" {
		e.t.Fatalf("create task returned empty id")
	}
	return out.ID
}

type taskDetail struct {
	Task struct {
		ID               string               `json:"id"`
		State            domain.TaskState     `json:"state"`
		Attempts         int                  `json:"attempts"`
		AssignedNode     *string              `json:"assigned_node"`
		RuntimeSessionID string               `json:"runtime_session_id"`
		RuntimeTurnID    string               `json:"runtime_turn_id"`
		Result           *domain.TaskResult   `json:"result"`
		Inputs           []domain.ArtifactRef `json:"inputs"`
		LastError        *domain.TaskError    `json:"last_error"`
		Metadata         map[string]string    `json:"metadata"`
		Version          int64                `json:"version"`
	} `json:"task"`
	Attempts []attemptDetail `json:"attempts"`
}

type attemptDetail struct {
	ID               string              `json:"id"`
	Number           int                 `json:"attempt_no"`
	NodeID           string              `json:"node_id"`
	State            domain.AttemptState `json:"state"`
	RuntimeSessionID string              `json:"runtime_session_id"`
	RuntimeTurnID    string              `json:"runtime_turn_id"`
	Result           *domain.TaskResult  `json:"result"`
	Error            *domain.TaskError   `json:"error"`
	Usage            domain.Usage        `json:"usage"`
}

func (e *env) getTask(id string) taskDetail {
	e.t.Helper()
	status, raw := e.do(http.MethodGet, "/v1/tasks/"+id, "", nil)
	if status != http.StatusOK {
		e.t.Fatalf("GET task %s status = %d body = %s", id, status, raw)
	}
	var out taskDetail
	if err := json.Unmarshal(raw, &out); err != nil {
		e.t.Fatalf("decode task detail: %v", err)
	}
	return out
}

func (e *env) waitTask(id string, timeout time.Duration, pred func(domain.Task) bool) domain.Task {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	var (
		got     domain.Task
		lastErr error
	)
	for {
		task, err := e.db.GetTask(context.Background(), domain.TaskID(id))
		if err != nil {
			lastErr = err
		} else {
			got = task
			if pred(task) {
				return task
			}
		}
		if time.Now().After(deadline) {
			attempts, _ := e.db.ListAttempts(context.Background(), domain.TaskID(id))
			e.t.Fatalf("task %s condition not met within %s: last=%+v err=%v attempts=%+v",
				id, timeout, got, lastErr, attempts)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (e *env) storeTask(id string) domain.Task {
	e.t.Helper()
	task, err := e.db.GetTask(context.Background(), domain.TaskID(id))
	if err != nil {
		e.t.Fatalf("GetTask %s: %v", id, err)
	}
	return task
}

func (e *env) attempts(id string) []domain.Attempt {
	e.t.Helper()
	attempts, err := e.db.ListAttempts(context.Background(), domain.TaskID(id))
	if err != nil {
		e.t.Fatalf("ListAttempts %s: %v", id, err)
	}
	return attempts
}

func (e *env) waitSubmitted(rt *testutil.FakeRuntime, n int, timeout time.Duration) []testutil.SubmittedTurn {
	e.t.Helper()
	testutil.Eventually(e.t, timeout, func() bool {
		return len(rt.SubmittedTurns()) >= n
	})
	return rt.SubmittedTurns()
}

func eventTypes(events []domain.TaskEvent) []string {
	out := make([]string, 0, len(events))
	for _, ev := range events {
		out = append(out, ev.Type)
	}
	return out
}

func hasSubsequence(seq []string, want ...string) bool {
	j := 0
	for _, s := range seq {
		if j < len(want) && s == want[j] {
			j++
		}
	}
	return j == len(want)
}

const taskBodyTemplate = `{
  "goal": "fix the login endpoint",
  "acceptance": "tests pass",
  "capabilities": {"required": %s},
  "max_attempts": %d,
  "timeout": %q,
  "result_format": %q,
  "aggregation": "none",
  "metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
}`

func taskBody(required string, maxAttempts int, timeout, resultFormat string) string {
	if required == "" {
		required = `{}`
	}
	return fmt.Sprintf(taskBodyTemplate, required, maxAttempts, timeout, resultFormat)
}
