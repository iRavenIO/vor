-- vor_deletion is a copy of the tombstones of the ledger, up to the block in vor_deletion_applied: one row for each
-- tombstone, found again by its block and its place. removed_at is the one thing that the ledger does not say: when a
-- read found that the data keys are gone. Nothing was released, so no row is carried over.
DROP TABLE vor_deletion;
CREATE TABLE vor_deletion (id TEXT PRIMARY KEY, device_id TEXT NOT NULL, stream TEXT NOT NULL, first_seq INTEGER NOT NULL,
  last_seq INTEGER NOT NULL, cause TEXT NOT NULL, said TEXT NOT NULL, note TEXT NOT NULL, by_ref TEXT NOT NULL,
  block INTEGER NOT NULL, place INTEGER NOT NULL, at INTEGER NOT NULL, removed_at INTEGER NOT NULL DEFAULT 0,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, UNIQUE (tenant_id, block, place)) STRICT;
CREATE INDEX vor_deletion_stream ON vor_deletion (tenant_id, device_id, stream);
CREATE TABLE vor_deletion_applied (tenant_id TEXT PRIMARY KEY, applied INTEGER NOT NULL,
  created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
