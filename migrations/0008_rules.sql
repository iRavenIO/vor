-- vor_class and vor_hold are a copy of what the ledger says, up to the block in vor_rule_applied: each change of a
-- retention class, and each hold that stands. A deletion is judged by the ledger. The tables only spare the reading.
CREATE TABLE vor_class (class TEXT NOT NULL, min_days INTEGER NOT NULL, max_days INTEGER NOT NULL, ground TEXT NOT NULL,
  counts_from INTEGER NOT NULL, at INTEGER NOT NULL, block INTEGER NOT NULL, place INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, block, place)) STRICT;
CREATE TABLE vor_hold (id TEXT NOT NULL, scope TEXT NOT NULL, device_id TEXT NOT NULL, stream TEXT NOT NULL, ref TEXT NOT NULL,
  block INTEGER NOT NULL, tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, id)) STRICT;
CREATE TABLE vor_rule_applied (tenant_id TEXT PRIMARY KEY, applied INTEGER NOT NULL,
  created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
