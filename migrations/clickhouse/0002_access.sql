-- Who read what: the entries access of the ledger, by what a list is asked by. ref is the reference of who read, and
-- for_ref that of the user for whom a key did.
CREATE TABLE IF NOT EXISTS {vor}.access (
  tenant String, n UInt64, i UInt32, at DateTime64(6,'UTC'), id String, what LowCardinality(String), sender String, stream String,
  ref String, for_ref String,
  INDEX by_sender sender TYPE bloom_filter GRANULARITY 4, INDEX by_ref (ref, for_ref) TYPE bloom_filter GRANULARITY 4
) ENGINE = ReplacingMergeTree ORDER BY (tenant, n, i);
