-- W-25: persisted infrastructure failure budget (§9.4). infra_failures counts
-- attempts that failed on node/transport infrastructure; max_infra_failures is
-- the task's independent ceiling before failing with infra_exhausted.
ALTER TABLE tasks ADD COLUMN infra_failures INTEGER NOT NULL DEFAULT 0;
ALTER TABLE tasks ADD COLUMN max_infra_failures INTEGER NOT NULL DEFAULT 5;
