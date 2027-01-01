-- vor_setting_entered is a copy of the newest entry "setting" of the ledger for each setting: the value that the ledger
-- has, and the block of that entry. A setting without a row has its default in the ledger.
CREATE TABLE vor_setting_entered (setting TEXT NOT NULL, value INTEGER NOT NULL, block INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, setting)) STRICT;
