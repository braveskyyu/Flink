-- =====================================================================
-- 04-03 Tumbling windows: totals per fixed, non-overlapping time slice
--   Scenario: hourly transaction count and amount per channel.
--   Input  (Kafka topic)       : ag03.txn                 (transactions)
--   Output (MongoDB collection): agg.ag03_hourly_volume   (one document per channel per hour)
-- =====================================================================

SET 'pipeline.name' = 'ag03-tumbling-windows';

CREATE TABLE txn (
  txn_id      STRING,
  channel     STRING,
  amount      DECIMAL(17, 2),
  event_time  TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka', 'topic' = 'ag03.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ag03',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE hourly_volume (
  channel       STRING,
  window_start  TIMESTAMP(3),
  window_end    TIMESTAMP(3),
  txn_count     BIGINT,
  total_amount  DECIMAL(38, 2),
  PRIMARY KEY (channel, window_start) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'agg', 'collection' = 'ag03_hourly_volume'
);

-- TUMBLE(TABLE txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR) puts every row into exactly one 1-hour window
-- and adds window_start / window_end; grouping by them gives one result per window (and per channel).
-- A window's result is emitted once, when the watermark passes window_end; after that its state is dropped.
INSERT INTO hourly_volume
SELECT channel, window_start, window_end, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM TABLE(TUMBLE(TABLE txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
GROUP BY channel, window_start, window_end;
