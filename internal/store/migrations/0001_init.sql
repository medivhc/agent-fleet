-- W-02: initial coordinator schema from docs/DESIGN.md §11.2.
-- Times are Unix milliseconds; JSON is stored as TEXT.

CREATE TABLE IF NOT EXISTS schema_migrations (
    version    INTEGER PRIMARY KEY,
    applied_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS nodes (
    id              TEXT PRIMARY KEY,
    endpoint        TEXT NOT NULL,
    status          TEXT NOT NULL,
    version         TEXT NOT NULL DEFAULT '',
    platform        TEXT NOT NULL DEFAULT '',
    capabilities_json TEXT NOT NULL DEFAULT '{}',
    labels_json     TEXT NOT NULL DEFAULT '{}',
    max_concurrent  INTEGER NOT NULL DEFAULT 1,
    running         INTEGER NOT NULL DEFAULT 0,
    queued          INTEGER NOT NULL DEFAULT 0,
    load            REAL NOT NULL DEFAULT 0,
    latency_ms      REAL NOT NULL DEFAULT 0,
    failure_count   INTEGER NOT NULL DEFAULT 0,
    cooldown_until  INTEGER,
    last_heartbeat  INTEGER NOT NULL,
    registered_at   INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    token_ref       TEXT NOT NULL DEFAULT '',
    CHECK (max_concurrent > 0),
    CHECK (status IN ('pending','healthy','degraded','draining','offline','quarantined'))
);

CREATE INDEX IF NOT EXISTS idx_nodes_status ON nodes(status, last_heartbeat);
CREATE INDEX IF NOT EXISTS idx_nodes_heartbeat ON nodes(last_heartbeat);

CREATE TABLE IF NOT EXISTS tasks (
    id                 TEXT PRIMARY KEY,
    parent_id          TEXT REFERENCES tasks(id) ON DELETE SET NULL,
    root_id            TEXT NOT NULL,
    issuer             TEXT NOT NULL,
    source             TEXT NOT NULL DEFAULT 'api',
    idempotency_key    TEXT,
    goal               TEXT NOT NULL,
    acceptance         TEXT NOT NULL DEFAULT '',
    capabilities_json  TEXT NOT NULL DEFAULT '{}',
    inputs_json        TEXT NOT NULL DEFAULT '[]',
    priority           INTEGER NOT NULL DEFAULT 0,
    state              TEXT NOT NULL,
    state_reason       TEXT NOT NULL DEFAULT '',
    attempts           INTEGER NOT NULL DEFAULT 0,
    max_attempts       INTEGER NOT NULL DEFAULT 1,
    timeout_ms         INTEGER,
    result_format      TEXT NOT NULL DEFAULT 'text',
    aggregation        TEXT NOT NULL DEFAULT 'none',
    assigned_node      TEXT REFERENCES nodes(id) ON DELETE SET NULL,
    runtime_session_id TEXT NOT NULL DEFAULT '',
    runtime_turn_id    TEXT NOT NULL DEFAULT '',
    result_json        TEXT,
    usage_total_json   TEXT,
    usage_winning_json TEXT,
    last_error_json    TEXT,
    deadline           INTEGER,
    next_attempt_at    INTEGER,
    lease_owner        TEXT NOT NULL DEFAULT '',
    lease_until        INTEGER,
    version            INTEGER NOT NULL DEFAULT 1,
    metadata_json      TEXT NOT NULL DEFAULT '{}',
    created_at         INTEGER NOT NULL,
    updated_at         INTEGER NOT NULL,
    started_at         INTEGER,
    finished_at        INTEGER,
    CHECK (state IN ('queued','scheduled','dispatching','running','aggregating',
                     'retry_wait','succeeded','failed','cancelled','awaiting_human')),
    CHECK (result_format IN ('text','json')),
    CHECK (aggregation IN ('none','all_success','any_success','quorum')),
    CHECK (attempts >= 0),
    CHECK (max_attempts >= 1)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_idem
    ON tasks(issuer, idempotency_key)
    WHERE idempotency_key IS NOT NULL AND idempotency_key <> '';

CREATE INDEX IF NOT EXISTS idx_tasks_runnable
    ON tasks(state, next_attempt_at, priority DESC, created_at);

CREATE INDEX IF NOT EXISTS idx_tasks_node
    ON tasks(assigned_node, state);

CREATE INDEX IF NOT EXISTS idx_tasks_parent
    ON tasks(parent_id, state);

CREATE INDEX IF NOT EXISTS idx_tasks_lease
    ON tasks(lease_until)
    WHERE lease_owner <> '';

CREATE TABLE IF NOT EXISTS task_attempts (
    id                 TEXT PRIMARY KEY,
    task_id            TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    attempt_no         INTEGER NOT NULL,
    node_id            TEXT NOT NULL REFERENCES nodes(id) ON DELETE RESTRICT,
    state              TEXT NOT NULL,
    idempotency_key    TEXT NOT NULL,
    runtime_session_id TEXT NOT NULL DEFAULT '',
    runtime_turn_id    TEXT NOT NULL DEFAULT '',
    last_event_id      INTEGER NOT NULL DEFAULT 0,
    last_message_seq   INTEGER NOT NULL DEFAULT 0,
    dispatch_at        INTEGER,
    started_at         INTEGER,
    finished_at        INTEGER,
    result_json        TEXT,
    error_json         TEXT,
    usage_json         TEXT,
    created_at         INTEGER NOT NULL,
    updated_at         INTEGER NOT NULL,
    UNIQUE(task_id, attempt_no),
    CHECK (state IN ('dispatching','running','succeeded','failed','cancelled','lost'))
);

CREATE INDEX IF NOT EXISTS idx_attempts_task ON task_attempts(task_id, attempt_no);
CREATE INDEX IF NOT EXISTS idx_attempts_node ON task_attempts(node_id, state);

CREATE UNIQUE INDEX IF NOT EXISTS idx_attempts_session
    ON task_attempts(runtime_session_id, runtime_turn_id)
    WHERE runtime_session_id <> '' AND runtime_turn_id <> '';

CREATE TABLE IF NOT EXISTS task_events (
    task_id    TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    seq        INTEGER NOT NULL,
    attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL,
    type       TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    created_at INTEGER NOT NULL,
    PRIMARY KEY (task_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_task_events_created ON task_events(created_at);

CREATE TABLE IF NOT EXISTS session_migrations (
    id          TEXT PRIMARY KEY,
    task_id     TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    attempt_id  TEXT REFERENCES task_attempts(id) ON DELETE SET NULL,
    from_node   TEXT NOT NULL,
    to_node     TEXT NOT NULL,
    mode        TEXT NOT NULL,   -- logical|physical
    state       TEXT NOT NULL,   -- planned|extracting|seeding|verifying|completed|failed
    bundle_ref  TEXT NOT NULL DEFAULT '',
    last_error  TEXT NOT NULL DEFAULT '',
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    completed_at INTEGER,
    CHECK (mode IN ('logical','physical')),
    CHECK (state IN ('planned','extracting','seeding','verifying','completed','failed'))
);

CREATE INDEX IF NOT EXISTS idx_migrations_task ON session_migrations(task_id, created_at);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope         TEXT NOT NULL,
    key           TEXT NOT NULL,
    request_hash  TEXT NOT NULL,
    status        INTEGER NOT NULL,
    response_json TEXT NOT NULL,
    created_at    INTEGER NOT NULL,
    expires_at    INTEGER NOT NULL,
    PRIMARY KEY (scope, key)
);

CREATE INDEX IF NOT EXISTS idx_idem_expires ON idempotency_keys(expires_at);

CREATE TABLE IF NOT EXISTS artifacts (
    id          TEXT PRIMARY KEY,
    task_id     TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    attempt_id  TEXT REFERENCES task_attempts(id) ON DELETE SET NULL,
    kind        TEXT NOT NULL,
    uri         TEXT NOT NULL,
    sha256      TEXT NOT NULL DEFAULT '',
    size        INTEGER NOT NULL DEFAULT 0,
    verified    INTEGER NOT NULL DEFAULT 0,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at  INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_artifacts_task ON artifacts(task_id, created_at);

CREATE TABLE IF NOT EXISTS coordinator_lease (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    owner      TEXT NOT NULL,
    expires_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_events (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    ts         INTEGER NOT NULL,
    actor      TEXT NOT NULL,
    action     TEXT NOT NULL,
    task_id    TEXT,
    node_id    TEXT,
    detail_json TEXT NOT NULL DEFAULT '{}',
    prev_hash  TEXT NOT NULL,
    hash       TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_ts ON audit_events(ts);
CREATE INDEX IF NOT EXISTS idx_audit_task ON audit_events(task_id, seq);
