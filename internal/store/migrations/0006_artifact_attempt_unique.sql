-- W-30: artifacts are the durable output-reference rows from §9.2/§11.2.
-- One attempt may declare the same URI only once; a replayed report must not
-- duplicate rows (attempt reports are exactly-once, this is defence in depth).
--
-- W-31: a database written before this index existed can already hold
-- duplicate (attempt_id, uri) pairs (only the deterministic id guarded them and
-- callers were free to pick their own id). Creating the index on such a
-- database would fail and, because this whole migration runs in one
-- transaction, leave the coordinator unable to start. Dedupe first, keeping the
-- earliest recorded row per pair — the same (created_at, id) order the listing
-- uses — so the surviving reference is the one that was recorded first.
DELETE FROM artifacts
WHERE attempt_id IS NOT NULL
  AND rowid IN (
      SELECT rowid FROM (
          SELECT rowid,
                 ROW_NUMBER() OVER (
                     PARTITION BY attempt_id, uri
                     ORDER BY created_at ASC, id ASC
                 ) AS rn
          FROM artifacts
          WHERE attempt_id IS NOT NULL
      )
      WHERE rn > 1
  );

CREATE UNIQUE INDEX IF NOT EXISTS idx_artifacts_attempt_uri
    ON artifacts(attempt_id, uri)
    WHERE attempt_id IS NOT NULL;
