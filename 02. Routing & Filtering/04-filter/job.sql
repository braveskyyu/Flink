-- =====================================================================
-- 02-04 Filter: keep only the events that match a condition
--   Input  (Kafka topic)       : rf04.txn            (all transactions)
--   Output (MongoDB collection): rf.rf04_txn_review  (transactions that need a manual review)
--   Rule: SGD, amount >= 10,000, channel ONLINE or BRANCH, not test data
-- =====================================================================

SET 'pipeline.name' = 'rf04-filter';

CREATE TABLE txn (
  txn_id      STRING,
  acct_no     STRING,
  channel     STRING,
  amount      DECIMAL(17, 2),
  ccy         STRING,
  remark      STRING,
  event_time  STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'rf04.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'rf04',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE txn_review (
  txn_id      STRING,
  acct_no     STRING,
  channel     STRING,
  amount      DECIMAL(17, 2),
  ccy         STRING,
  remark      STRING,
  event_time  STRING,
  PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'rf', 'collection' = 'rf04_txn_review'
);

-- Filtering is just WHERE, written exactly as in a regular database:
--   =, >=           comparisons
--   IN (...)        value in a list
--   NOT LIKE '%x%'  does not contain a string
--   COALESCE(x, '') treat NULL as an empty string, so a NULL remark does not make the condition "unknown" and drop the row
INSERT INTO txn_review
SELECT *
FROM txn
WHERE ccy = 'SGD'
  AND amount >= 10000
  AND channel IN ('ONLINE', 'BRANCH')
  AND COALESCE(remark, '') NOT LIKE '%TEST%';
