-- =====================================================================
-- 04-04 Hopping windows: fixed-size windows that overlap
--   Scenario: card spend over the last 1 hour, recalculated every 30 minutes.
--   Input  (Kafka topic)       : ag04.card_txn             (card transactions)
--   Output (MongoDB collection): agg.ag04_rolling_spend    (one document per card per window)
-- =====================================================================

SET 'pipeline.name' = 'ag04-hopping-windows';

CREATE TABLE card_txn (
  txn_id      STRING,
  card_no     STRING,
  amount      DECIMAL(17, 2),
  event_time  TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka', 'topic' = 'ag04.card_txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ag04',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE rolling_spend (
  card_no       STRING,
  window_start  TIMESTAMP(3),
  window_end    TIMESTAMP(3),
  txn_count     BIGINT,
  total_amount  DECIMAL(38, 2),
  PRIMARY KEY (card_no, window_start) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'agg', 'collection' = 'ag04_rolling_spend'
);

-- HOP(TABLE t, DESCRIPTOR(time), slide, size): a new window starts every "slide" and lasts "size".
-- Note the order: the slide (30 minutes) comes BEFORE the size (1 hour).
-- With size / slide = 2, every row belongs to 2 windows, e.g. 10:10 is in 09:30-10:30 and 10:00-11:00.
INSERT INTO rolling_spend
SELECT card_no, window_start, window_end, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM TABLE(HOP(TABLE card_txn, DESCRIPTOR(event_time), INTERVAL '30' MINUTE, INTERVAL '1' HOUR))
GROUP BY card_no, window_start, window_end;
