-- =====================================================================
-- 05-08 Top-N per time window: a ranking for every window
--   Scenario: the top 2 merchants by card spend in each hour.
--   Input  (Kafka topic)       : ag08.card_txn                   (card transactions)
--   Output (MongoDB collection): agg.ag08_hourly_top_merchants   (2 documents per hour, one per rank)
-- =====================================================================

SET 'pipeline.name' = 'ag08-top-n-per-window';

CREATE TABLE card_txn (
  txn_id      STRING,
  merchant    STRING,
  amount      DECIMAL(17, 2),
  event_time  TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka', 'topic' = 'ag08.card_txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ag08',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE hourly_top_merchants (
  window_start   TIMESTAMP(3),
  window_end     TIMESTAMP(3),
  merchant_rank  BIGINT,
  merchant       STRING,
  total_spend    DECIMAL(38, 2),
  PRIMARY KEY (window_start, merchant_rank) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'agg', 'collection' = 'ag08_hourly_top_merchants'
);

-- Two layers:
--   inner : spend per merchant per 1-hour tumbling window (as in 05-03)
--   outer : rank merchants within each window - PARTITION BY window_start, window_end - and keep the top 2.
-- Each hour's ranking is final and emitted once, when the window closes; unlike 05-07 it never changes afterwards.
INSERT INTO hourly_top_merchants
SELECT window_start, window_end, rn AS merchant_rank, merchant, total_spend
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY total_spend DESC) AS rn
  FROM (
    SELECT window_start, window_end, merchant, SUM(amount) AS total_spend
    FROM TABLE(TUMBLE(TABLE card_txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
    GROUP BY window_start, window_end, merchant
  )
)
WHERE rn <= 2;
