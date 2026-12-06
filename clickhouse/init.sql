-- Real-time lane: Redpanda topic `txn` -> Kafka engine -> MVs. Runs once on first start (empty data dir).
CREATE DATABASE IF NOT EXISTS txn;

-- ts stays String here: the Kafka engine parses JSON itself, and ISO8601 with "+00:00" is safest parsed in the MV.
CREATE TABLE txn.queue (txn_id String, account String, amount Float64, type String, channel String, ts String)
ENGINE = Kafka SETTINGS
  kafka_broker_list = 'redpanda:9092', kafka_topic_list = 'txn',
  kafka_group_name = 'clickhouse-txn',  -- own group; Spark uses its own, so both lanes read every event
  kafka_format = 'JSONEachRow',
  kafka_skip_broken_messages = 100;  -- ponytail: bad JSON is dropped silently; add a dead-letter table (kafka_handle_error_mode='stream') when producers are untrusted

-- At-least-once: a redelivered txn_id collapses to one row on merge. Query with FINAL for exact counts.
-- ponytail: ORDER BY txn_id only, no partition/TTL; add PARTITION BY toDate(ts) + TTL when the table outgrows a laptop.
CREATE TABLE txn.raw (txn_id String, account String, amount Float64, type LowCardinality(String),
  channel LowCardinality(String), ts DateTime64(3, 'UTC'))
ENGINE = ReplacingMergeTree ORDER BY txn_id;

CREATE MATERIALIZED VIEW txn.raw_mv TO txn.raw AS
SELECT txn_id, account, amount, type, channel, parseDateTime64BestEffort(ts, 3, 'UTC') AS ts FROM txn.queue;

-- ponytail: this MV sees every delivery, so a redelivered event is double counted here (raw FINAL stays exact).
-- Fine for a live dashboard; for exact aggregates, query raw FINAL or use AggregatingMergeTree keyed on txn_id state.
CREATE TABLE txn.per_minute (minute DateTime('UTC'), channel LowCardinality(String), txn_count UInt64, total_amount Float64)
ENGINE = SummingMergeTree ORDER BY (minute, channel);

CREATE MATERIALIZED VIEW txn.per_minute_mv TO txn.per_minute AS
SELECT toStartOfMinute(parseDateTime64BestEffort(ts, 3, 'UTC')) AS minute, channel,
  count() AS txn_count, sum(amount) AS total_amount
FROM txn.queue GROUP BY minute, channel;
