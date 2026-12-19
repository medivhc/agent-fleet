-- W-26: persisted consecutive infrastructure dispatch failure streak (§7.7).
-- Kept separate from probe failure_count so a successful health probe cannot
-- erase the dispatch circuit-breaker history.
ALTER TABLE nodes ADD COLUMN dispatch_failures INTEGER NOT NULL DEFAULT 0;
