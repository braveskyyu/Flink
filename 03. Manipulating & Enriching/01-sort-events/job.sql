-- =====================================================================
-- 03-01 Sort events: re-order out-of-order events by event time
--   Input  (Kafka topic): me01.txn          (transactions, arriving out of order)
--   Output (Kafka topic): me01.txn-sorted   (the same transactions, in event-time order)
-- The output is a Kafka topic, not MongoDB: order is a property of a stream; a collection has no order.
-- =====================================================================

SET 'pipeline.name' = 'me01-sort-events';

-- The watermark allows events to arrive up to 10 minutes late.
-- Flink holds events back until the watermark passes them, then releases them sorted by event_time.
-- scan.watermark.emit.strategy = on-event: update the watermark after every event instead of periodically
--   (default: every 200 ms), so the result is the same no matter how fast the messages are read.
CREATE TABLE txn (
  txn_id      STRING,
  acct_no     STRING,
  amount      DECIMAL(17, 2),
  event_time  TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '10' MINUTE
) WITH (
  'connector' = 'kafka', 'topic' = 'me01.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'me01',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json',
  'scan.watermark.emit.strategy' = 'on-event'
);

CREATE TABLE txn_sorted (
  txn_id      STRING,
  acct_no     STRING,
  amount      DECIMAL(17, 2),
  event_time  TIMESTAMP(3)
) WITH (
  'connector' = 'kafka', 'topic' = 'me01.txn-sorted',
  'properties.bootstrap.servers' = 'broker:9092', 'format' = 'json',
  'json.encode.decimal-as-plain-number' = 'true'
);

-- In a streaming query, ORDER BY must start with a time attribute in ascending order.
-- Events older than the current watermark when they arrive are too late to be sorted in and are dropped.
INSERT INTO txn_sorted
SELECT txn_id, acct_no, amount, event_time
FROM txn
ORDER BY event_time;
