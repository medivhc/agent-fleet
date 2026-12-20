-- W-31: the artifact listing is paginated on the (created_at, id) cursor
-- (§12.1). The W-02 index idx_artifacts_task(task_id, created_at) narrows to a
-- task but still needs a sort for the id tie-break, which matters once a task
-- has many attempts. This covering index serves the page query's ORDER BY
-- directly, including the seek past the cursor.
CREATE INDEX IF NOT EXISTS idx_artifacts_task_page
    ON artifacts(task_id, created_at, id);
