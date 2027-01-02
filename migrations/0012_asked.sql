-- vor_asked are the deletions that one person asked for and that wait for a second one. The ledger knows nothing of them.
-- sealed holds who asked and the reason, under odin-vor-notes. A row ends with the deletion, or at ends_at.
CREATE TABLE vor_asked (id TEXT PRIMARY KEY, sender_id TEXT NOT NULL, device_id TEXT NOT NULL, stream TEXT NOT NULL, sealed TEXT NOT NULL,
  at INTEGER NOT NULL, ends_at INTEGER NOT NULL, tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
  UNIQUE (tenant_id, sender_id, stream)) STRICT;
