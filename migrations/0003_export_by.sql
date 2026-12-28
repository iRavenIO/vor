-- The one who asked for an export stands in the table as a reference. Nothing was released, so no row is carried over.
DROP TABLE vor_export;
CREATE TABLE vor_export (id TEXT PRIMARY KEY, state TEXT NOT NULL, by_ref TEXT NOT NULL, asked TEXT NOT NULL, files TEXT NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
