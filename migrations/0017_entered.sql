-- vor_entered is a copy of the newest entry of the ledger for each thing that the ledger says again when it changes: a
-- setting, the version that writes (writer), and the state of an alert (alert and its key). value is what the entry says: a
-- number, a hash, a version or a state. Without a row the ledger has the default. It follows vor_setting_entered, which could
-- hold numbers alone.
CREATE TABLE vor_entered (about TEXT NOT NULL, value TEXT NOT NULL, block INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, about)) STRICT;
INSERT INTO vor_entered (about, value, block, tenant_id, created_at, updated_at)
  SELECT setting, CAST(value AS TEXT), block, tenant_id, created_at, updated_at FROM vor_setting_entered;
DROP TABLE vor_setting_entered;
