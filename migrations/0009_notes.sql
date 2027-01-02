-- vor_note is a copy of what the ledger says of the notes, up to the block in vor_note_applied: one row for each note
-- that an entry names, with the place of that entry and the block of the tombstone that ends the note. removed_at is the
-- one thing that the ledger does not say: when a read found that the object is gone.
CREATE TABLE vor_note (id TEXT NOT NULL, block INTEGER NOT NULL, place INTEGER NOT NULL, at INTEGER NOT NULL,
  end_block INTEGER NOT NULL DEFAULT 0, ended_at INTEGER NOT NULL DEFAULT 0, removed_at INTEGER NOT NULL DEFAULT 0,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, id)) STRICT;
CREATE INDEX vor_note_age ON vor_note (tenant_id, end_block, at);
CREATE TABLE vor_note_applied (tenant_id TEXT PRIMARY KEY, applied INTEGER NOT NULL,
  created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
