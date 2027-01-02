-- The events act: what was done, refused, held or only tried, by where it was. A column holds a name, an id, a number, a digest
-- or a word of a closed list. unknown is how many members the event had that this release does not know.
CREATE TABLE IF NOT EXISTS {vor}.acts (
  tenant String, place_kind LowCardinality(String), place String, place_id String, ts DateTime64(6,'UTC'),
  sender String, stream String, seq UInt64, action LowCardinality(String), class LowCardinality(String), digest String,
  for_ref String, by_ref String, run String, kit String, kit_digest String,
  policy String, policy_version UInt32, grant_id String, rule_block String,
  evidence_kind Array(LowCardinality(String)), evidence_id Array(String), evidence_by Array(String),
  trust LowCardinality(String), closed UInt32, nth UInt32, most UInt32, try UInt8,
  result LowCardinality(String), result_rule String, unknown UInt32, received_at DateTime64(6,'UTC'), block UInt64,
  INDEX by_run run TYPE bloom_filter GRANULARITY 4
) ENGINE = ReplacingMergeTree ORDER BY (tenant, place_kind, place, place_id, ts, sender, stream, seq);
