-- When the openings of an erased person were seen to be gone, in milliseconds, or 0 while they may still be there. It is in no
-- ledger: without it the next sweep looks again and writes the time of that.
ALTER TABLE vor_person_erased ADD COLUMN removed_at INTEGER NOT NULL DEFAULT 0;
-- vor_erasure is a copy of the newest entry erasure of each reference. vor_erasure_again has those that a restore gave up. Each
-- is asked for again in the ledger, and its row then goes. by_ref is who accepted the restore, or empty.
CREATE TABLE vor_erasure (ref TEXT NOT NULL, block INTEGER NOT NULL, said TEXT NOT NULL, note TEXT NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, ref)) STRICT;
CREATE TABLE vor_erasure_again (ref TEXT NOT NULL, said TEXT NOT NULL, note TEXT NOT NULL, by_ref TEXT NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, ref)) STRICT;
