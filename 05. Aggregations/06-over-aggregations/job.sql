-- =====================================================================
-- 05-06 OVER aggregations: an aggregate over a time range, calculated for every single event
--   Scenario: velocity check - for each card transaction, how many transactions and how much spend
--             the same card had in the preceding hour; flag 4 or more transactions in an hour.
--   Input  (Kafka topic)       : ag06.card_txn           (card transactions)
--   Output (MongoDB collection): agg.ag06_txn_velocity   (one document per transaction)
-- =====================================================================

SET 'pipeline.name' = 'ag06-over-aggregations';

CREATE TABLE card_txn (
  txn_id      STRING,
  card_no     STRING,
  amount      DECIMAL(17, 2),
  event_time  TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka', 'topic' = 'ag06.card_txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ag06',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE txn_velocity (
  txn_id           STRING,
  card_no          STRING,
  event_time       TIMESTAMP(3),
  amount           DECIMAL(17, 2),
  txn_count_1h     BIGINT,
  spend_1h         DECIMAL(38, 2),
  high_velocity    BOOLEAN,
  PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'agg', 'collection' = 'ag06_txn_velocity'
);

-- Unlike GROUP BY, an OVER aggregation keeps every input row and adds aggregate columns to it.
-- w = rows of the same card, ordered by event time, from 1 hour before the current row up to the current row.
-- ORDER BY must be a time attribute; RANGE ... INTERVAL '1' HOUR PRECEDING defines the frame by time.
-- The outer query adds the flag, because the window results are columns of the inner query.
INSERT INTO txn_velocity
SELECT txn_id, card_no, event_time, amount, txn_count_1h, spend_1h, txn_count_1h >= 4 AS high_velocity
FROM (
  SELECT
    txn_id, card_no, CAST(event_time AS TIMESTAMP(3)) AS event_time, amount,
    COUNT(*)    OVER w AS txn_count_1h,
    SUM(amount) OVER w AS spend_1h
  FROM card_txn
  WINDOW w AS (
    PARTITION BY card_no
    ORDER BY event_time
    RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW
  )
);
