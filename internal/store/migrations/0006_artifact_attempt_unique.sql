-- W-30: artifacts are the durable output-reference rows from §9.2/§11.2.
-- One attempt may declare the same URI only once; a replayed report must not
-- duplicate rows (attempt reports are exactly-once, this is defence in depth).
CREATE UNIQUE INDEX IF NOT EXISTS idx_artifacts_attempt_uri
    ON artifacts(attempt_id, uri)
    WHERE attempt_id IS NOT NULL;
