-- =====================================================================
-- 03-05 Deduplicate: the same event was sent several times; keep only the first one
--   Input  (Kafka topic)       : rf05.payment           (payment events, with repeated txn_id values)
--   Output (MongoDB collection): rf.rf05_payment_dedup  (one document per txn_id)
-- =====================================================================

SET 'pipeline.name' = 'rf05-deduplicate';

-- Deduplication must ORDER BY a time attribute, so event_time gets a watermark to make it the event time
CREATE TABLE payment (
  txn_id      STRING,
  acct_no     STRING,
  amount      DECIMAL(17, 2),
  event_time  TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka', 'topic' = 'rf05.payment',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'rf05',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

-- The sink has a primary key (txn_id), so it runs in upsert mode and accepts updates
CREATE TABLE payment_dedup (
  txn_id      STRING,
  acct_no     STRING,
  amount      DECIMAL(17, 2),
  event_time  TIMESTAMP(3),
  PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'rf', 'collection' = 'rf05_payment_dedup'
);

-- The standard deduplication pattern in Flink SQL:
--   ROW_NUMBER() OVER (PARTITION BY <dedup key> ORDER BY <time attribute> ASC) ... WHERE rn = 1
--   PARTITION BY txn_id     : rows with the same txn_id are the same event
--   ORDER BY event_time ASC : keep the row with the earliest event time; DESC keeps the latest one
-- When keeping the first row by event time, a duplicate with an earlier event_time may still arrive later,
-- and the result must then be updated to that row. So this query emits updates, which the upsert sink handles.
INSERT INTO payment_dedup
SELECT txn_id, acct_no, amount, event_time
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY event_time ASC) AS rn
  FROM payment
)
WHERE rn = 1;
