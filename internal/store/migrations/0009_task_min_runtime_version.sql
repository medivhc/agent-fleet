-- W-38: optional per-task runtime version floor for the §7.2 #5 hard filter.
-- Existing tasks have no constraint (empty floor).
ALTER TABLE tasks ADD COLUMN min_runtime_version TEXT NOT NULL DEFAULT '';
