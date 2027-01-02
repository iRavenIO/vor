-- vor_restored is the newest accepted restore that the tables know: epoch is the one that began with it, and indexed is the
-- one for which the index was last emptied. Until both are there the tables and the index speak of blocks that are gone.
CREATE TABLE vor_restored (tenant_id TEXT PRIMARY KEY, epoch INTEGER NOT NULL, indexed INTEGER NOT NULL DEFAULT 0,
  created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
-- vor_deletion_again has the deletions whose tombstone a restore gave up. Each is carried out again, and its row then goes.
-- by_ref is who accepted the restore: the new tombstone is written on their word.
CREATE TABLE vor_deletion_again (tenant_id TEXT NOT NULL, device_id TEXT NOT NULL, stream TEXT NOT NULL, last_seq INTEGER NOT NULL,
  cause TEXT NOT NULL, said TEXT NOT NULL, note TEXT NOT NULL, by_ref TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, device_id, stream)) STRICT;
