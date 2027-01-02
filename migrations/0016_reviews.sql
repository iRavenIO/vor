-- vor_review is a copy of what the ledger says of the reviews, up to the block in vor_review_applied: one row for each, with
-- the place of its entry. from_at and to_at are in microseconds. applied_hash is the hash of that block: a store that was put
-- back can hold another block under its number, and the rows are then made again.
CREATE TABLE vor_review (block INTEGER NOT NULL, place INTEGER NOT NULL, scope TEXT NOT NULL, device_id TEXT NOT NULL, stream TEXT NOT NULL,
  from_at INTEGER NOT NULL, to_at INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, block, place)) STRICT;
CREATE INDEX vor_review_scope ON vor_review (tenant_id, scope, to_at);
CREATE TABLE vor_review_applied (tenant_id TEXT PRIMARY KEY, applied INTEGER NOT NULL, applied_hash TEXT NOT NULL,
  created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
