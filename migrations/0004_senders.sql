-- vor_sender and vor_sender_key are a copy of the entries "sender" of the ledger, up to the block in vor_mark.applied.
-- Nothing was released, so no row is carried over.
DROP TABLE vor_sender;
CREATE TABLE vor_sender (id TEXT NOT NULL, device_id TEXT NOT NULL, owner_ref TEXT NOT NULL, sort TEXT NOT NULL, class TEXT NOT NULL,
  state TEXT NOT NULL, previous TEXT NOT NULL, enrolled_block INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, id)) STRICT;
DROP TABLE vor_sender_key;
CREATE TABLE vor_sender_key (sender_id TEXT NOT NULL, key_id TEXT NOT NULL, alg TEXT NOT NULL, public_key TEXT NOT NULL,
  from_block INTEGER NOT NULL, until_block INTEGER NOT NULL DEFAULT 0,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, sender_id, key_id)) STRICT;
-- The label is what the owner calls the sender. It is in no entry of the ledger, so it is not in the copy either.
CREATE TABLE vor_sender_label (sender_id TEXT NOT NULL, label TEXT NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, sender_id)) STRICT;
