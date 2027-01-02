-- vor_hold also keeps the holds that were released, with the place of both entries, so that they can be listed. The rows are a
-- copy of the ledger and are made again from it. Nothing was released, so none is carried over.
DROP TABLE vor_hold;
CREATE TABLE vor_hold (id TEXT NOT NULL, scope TEXT NOT NULL, device_id TEXT NOT NULL, stream TEXT NOT NULL, ref TEXT NOT NULL,
  block INTEGER NOT NULL, place INTEGER NOT NULL, released_block INTEGER NOT NULL DEFAULT 0, released_place INTEGER NOT NULL DEFAULT 0,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, id)) STRICT;
DELETE FROM vor_class;
DELETE FROM vor_rule_applied;
