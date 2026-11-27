-- =====================================================================
-- 05-05 Cumulating windows: a running total that restarts every period, reported at every step
--   Scenario: daily card spend so far, reported every hour, flagged once it exceeds a 1,000 daily limit.
--   Input  (Kafka topic)       : ag05.card_txn            (card transactions)
--   Output (MongoDB collection): agg.ag05_daily_spend     (one document per card per hourly step)
-- =====================================================================

SET 'pipeline.name' = 'ag05-cumulating-windows';

CREATE TABLE card_txn (
  txn_id      STRING,
  card_no     STRING,
  amount      DECIMAL(17, 2),
  event_time  TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka', 'topic' = 'ag05.card_txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ag05',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE daily_spend (
  card_no         STRING,
  window_start    TIMESTAMP(3),
  window_end      TIMESTAMP(3),
  spent_so_far    DECIMAL(38, 2),
  over_limit      BOOLEAN,
  PRIMARY KEY (card_no, window_start, window_end) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'agg', 'collection' = 'ag05_daily_spend'
);

-- CUMULATE(TABLE t, DESCRIPTOR(time), step, max size):
--   all windows of a day start at 00:00; their ends grow by one step (1 hour) up to the max size (1 day):
--   [00:00, 01:00), [00:00, 02:00), ... [00:00, 24:00). Each one is emitted when the watermark passes its end,
--   so you get the day's running total every hour instead of only at midnight.
INSERT INTO daily_spend
SELECT
  card_no, window_start, window_end,
  SUM(amount)          AS spent_so_far,
  SUM(amount) > 1000   AS over_limit
FROM TABLE(CUMULATE(TABLE card_txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR, INTERVAL '1' DAY))
GROUP BY card_no, window_start, window_end;
