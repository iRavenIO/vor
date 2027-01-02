-- An export knows the newest block of the ledger when its files were made, and the block of its own entry. Nothing was
-- released, so no row is carried over.
DROP TABLE vor_export;
CREATE TABLE vor_export (id TEXT PRIMARY KEY, state TEXT NOT NULL, by_ref TEXT NOT NULL, asked TEXT NOT NULL, files TEXT NOT NULL,
  head INTEGER NOT NULL, block INTEGER NOT NULL, tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
