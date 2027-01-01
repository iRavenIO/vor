-- The index of Vör: what the ledger holds, for lists and searches. The truth stays in the object store, and every table
-- can be emptied and built again from it. No column holds content of a record. Each table replaces a row with the same
-- key, so a block that is indexed twice stands once.
CREATE TABLE IF NOT EXISTS {vor}.records (
  tenant String, sender String, stream String, seq UInt64, hash16 FixedString(16),
  ts DateTime64(6,'UTC'), kind LowCardinality(String), origin LowCardinality(String), outcome LowCardinality(String),
  received_at DateTime64(6,'UTC'), block UInt64
) ENGINE = ReplacingMergeTree ORDER BY (tenant, sender, stream, seq);
-- +next
CREATE TABLE IF NOT EXISTS {vor}.segments (
  tenant String, sender String, stream String, first UInt64, last UInt64, head String, object String,
  object_hash String, plain_hash String, key String, seal_seq UInt64, seal_ts Int64, ahead UInt8,
  class LowCardinality(String), block UInt64
) ENGINE = ReplacingMergeTree ORDER BY (tenant, sender, stream, first);
-- +next
CREATE TABLE IF NOT EXISTS {vor}.streams (
  tenant String, sender String, stream String, first_ts DateTime64(6,'UTC'), last_ts DateTime64(6,'UTC'),
  last_seq UInt64, records UInt64, state LowCardinality(String)
) ENGINE = ReplacingMergeTree ORDER BY (tenant, sender, stream);
-- +next
-- i is the place of the entry in its block. The rows of a block are written last and at once, so the highest n says how
-- far the index has reached.
CREATE TABLE IF NOT EXISTS {vor}.ledger (
  tenant String, n UInt64, i UInt32, at DateTime64(6,'UTC'), kind LowCardinality(String), sender String, stream String,
  INDEX by_stream stream TYPE bloom_filter GRANULARITY 4
) ENGINE = ReplacingMergeTree ORDER BY (tenant, n, i);
