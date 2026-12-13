-- W-11: node weight is a routing input (§7.3). The W-02 DDL omitted it
-- because weight lived only in configuration; persist it so routing survives
-- re-registration and node snapshots stay self-contained.
ALTER TABLE nodes ADD COLUMN weight REAL NOT NULL DEFAULT 1;
