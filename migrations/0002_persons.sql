-- A person or a key stands in these tables as a reference, "vp_" and 26 characters, never with an id, a name or a text that
-- a person typed, but for the label of a sender. Nothing was released, so no row is carried over.
DROP TABLE vor_sender;
CREATE TABLE vor_sender (id TEXT PRIMARY KEY, device_id TEXT NOT NULL UNIQUE, owner_ref TEXT NOT NULL, label TEXT NOT NULL,
  state TEXT NOT NULL, previous TEXT NOT NULL DEFAULT '', enrolled_block INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
-- said is the digest of the reason. The reason itself lies in the sealed object of the note.
DROP TABLE vor_deletion;
CREATE TABLE vor_deletion (id TEXT PRIMARY KEY, sender_id TEXT NOT NULL, stream TEXT NOT NULL, said TEXT NOT NULL, note TEXT NOT NULL,
  by_ref TEXT NOT NULL, block INTEGER NOT NULL, removed_at INTEGER NOT NULL DEFAULT 0,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
-- vor_person and vor_person_erased are a copy of what the ledger says, up to the block in vor_person_applied: each commitment
-- of a reference with the newest block that has it and the place in the block, and each reference that has a tombstone.
CREATE TABLE vor_person (ref TEXT NOT NULL, commitment TEXT NOT NULL, block INTEGER NOT NULL, place INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, ref, commitment)) STRICT;
CREATE TABLE vor_person_erased (ref TEXT NOT NULL, block INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, ref)) STRICT;
CREATE TABLE vor_person_applied (tenant_id TEXT PRIMARY KEY, applied INTEGER NOT NULL,
  created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
-- lookup is an HMAC over the id of the person. The row goes when the reference is erased. A person has one reference with
-- current = 1, which new acts take. Others are there only when a database was put back: they keep the lookup, so that an
-- erasure finds them. The key of the HMAC is sealed by the key service.
CREATE TABLE vor_person_lookup (ref TEXT NOT NULL, lookup TEXT NOT NULL, current INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, ref)) STRICT;
CREATE UNIQUE INDEX vor_person_lookup_current ON vor_person_lookup (tenant_id, lookup) WHERE current = 1;
CREATE TABLE vor_person_key (tenant_id TEXT PRIMARY KEY, sealed_key TEXT NOT NULL,
  created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
