-- vor_later_head has the blocks that Vör signed and that the object store was found to lack. While the store lacks one of
-- them no copy writes.
CREATE TABLE vor_later_head (tenant_id TEXT NOT NULL, epoch INTEGER NOT NULL, n INTEGER NOT NULL, hash TEXT NOT NULL,
  created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, epoch, n, hash)) STRICT;
