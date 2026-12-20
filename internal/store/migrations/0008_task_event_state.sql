-- W-34: task_events retention deletes old rows (§11.5), which erased the
-- evidence needed to answer two replay questions from §12.5:
--   1. whether a Last-Event-ID cursor is older than the retained window
--      (X-Fleet-Replay-Truncated), and
--   2. what the next seq is after a task's events were pruned (seq must never
--      restart at 1 for a live task).
-- One row per task records the highest seq ever deleted by retention. Rows
-- cascade with the task; a missing row means nothing has been pruned (floor 0).
CREATE TABLE IF NOT EXISTS task_event_state (
    task_id            TEXT PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    pruned_through_seq INTEGER NOT NULL DEFAULT 0,
    CHECK (pruned_through_seq >= 0)
);
