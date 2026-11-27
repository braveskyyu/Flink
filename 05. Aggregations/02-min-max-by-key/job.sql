-- =====================================================================
-- 05-02 Min or max field value by key: smallest and largest transaction per account
--   Input  (Kafka topic)       : ag02.txn               (transactions)
--   Output (MongoDB collection): agg.ag02_txn_min_max   (one document per account)
-- =====================================================================

SET 'pipeline.name' = 'ag02-min-max-by-key';

CREATE TABLE txn (
  txn_id   STRING,
  acct_no  STRING,
  amount   DECIMAL(17, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'ag02.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ag02',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE txn_min_max (
  acct_no     STRING,
  min_amount  DECIMAL(17, 2),
  max_amount  DECIMAL(17, 2),
  txn_count   BIGINT,
  PRIMARY KEY (acct_no) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'agg', 'collection' = 'ag02_txn_min_max'
);

-- MIN / MAX per key work like COUNT in 05-01: an updating result per account, kept in state
INSERT INTO txn_min_max
SELECT acct_no, MIN(amount) AS min_amount, MAX(amount) AS max_amount, COUNT(*) AS txn_count
FROM txn
GROUP BY acct_no;
