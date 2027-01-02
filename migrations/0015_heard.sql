-- When a batch of a sender was taken last, to the hour. It is in no ledger: without the row the sender counts as heard now.
CREATE TABLE vor_sender_heard (sender_id TEXT NOT NULL, heard_at INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, sender_id)) STRICT;
