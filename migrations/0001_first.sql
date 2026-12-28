-- Times are in milliseconds, and a time or a block of 0 is one that has not come. The ledger in the object store says what
-- is true; vor_sender, vor_sender_key and vor_mark are a copy of what it says, up to the block in vor_mark.applied.
CREATE TABLE vor_sender (id TEXT PRIMARY KEY, device_id TEXT NOT NULL UNIQUE, owner_kind TEXT NOT NULL, owner_id TEXT NOT NULL, label TEXT NOT NULL,
  state TEXT NOT NULL, previous TEXT NOT NULL DEFAULT '', enrolled_block INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
CREATE TABLE vor_sender_key (sender_id TEXT NOT NULL, key_id TEXT NOT NULL, alg TEXT NOT NULL, public_key TEXT NOT NULL,
  from_block INTEGER NOT NULL, until_block INTEGER NOT NULL DEFAULT 0,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (sender_id, key_id)) STRICT;
-- sealed_private is sealed by the key service. The public key is base64, and key_id is the digest of its bytes.
CREATE TABLE vor_receipt_key (epoch INTEGER NOT NULL, alg TEXT NOT NULL, key_id TEXT NOT NULL UNIQUE, public_key TEXT NOT NULL,
  sealed_private TEXT NOT NULL, from_block INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, epoch, alg)) STRICT;
CREATE TABLE vor_mark (tenant_id TEXT PRIMARY KEY, epoch INTEGER NOT NULL, n INTEGER NOT NULL, hash TEXT NOT NULL, applied INTEGER NOT NULL,
  created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
CREATE TABLE vor_deletion (id TEXT PRIMARY KEY, sender_id TEXT NOT NULL, stream TEXT NOT NULL, reason TEXT NOT NULL, salt TEXT NOT NULL,
  "by" TEXT NOT NULL, block INTEGER NOT NULL, removed_at INTEGER NOT NULL DEFAULT 0,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
CREATE TABLE vor_export (id TEXT PRIMARY KEY, state TEXT NOT NULL, "by" TEXT NOT NULL, asked TEXT NOT NULL, files TEXT NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
