-- The starts and the ends of the parts of runs. what is started or ended, and a row has only the columns of its own event.
CREATE TABLE IF NOT EXISTS {vor}.runs (
  tenant String, run String, part UInt32, what LowCardinality(String), ts DateTime64(6,'UTC'), sender String, stream String, seq UInt64,
  origin_kind LowCardinality(String), origin String, origin_event String, for_ref String, scopes Array(String),
  credits UInt64, calls UInt32, seconds UInt32, need Array(String),
  policy_kind Array(LowCardinality(String)), policy_epoch Array(UInt64), policy_seq Array(UInt64),
  kit String, kit_digest String, level LowCardinality(String), tools_digest String, tools Array(String),
  profile_agent Array(String), profile_digest Array(String),
  end LowCardinality(String), cause LowCardinality(String), sent UInt32, refused UInt32, held UInt32, unsure UInt32, cost UInt64,
  journal_digest String, unknown UInt32, received_at DateTime64(6,'UTC'), block UInt64
) ENGINE = ReplacingMergeTree ORDER BY (tenant, run, part, what, sender, stream, seq);
