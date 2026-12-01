-- =====================================================================
-- 05-05 Monitoring and troubleshooting: a job that cannot keep up with its input
--   Input  (Kafka topic)       : ft05.txn                 (5,000 transactions per second from generate.sql)
--   Output (MongoDB collection): ft.ft05_account_totals   (one document per account: count and total)
--
-- This job has a performance problem on purpose. Find it with the README, then resume with job-fixed.sql.
-- =====================================================================

SET 'pipeline.name' = 'ft05-monitoring';

-- Checkpoints also commit the Kafka offsets of the consumer group ft05; the consumer lag is measured against them.
SET 'execution.checkpointing.interval' = '10s';

CREATE TABLE txn (
  txn_id   STRING,
  acct_no  STRING,
  amount   DECIMAL(17, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'ft05.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ft05',
  'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json'
);

CREATE TABLE account_totals (
  acct_no       STRING,
  txn_count     BIGINT,
  total_amount  DECIMAL(38, 2),
  PRIMARY KEY (acct_no) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'ft', 'collection' = 'ft05_account_totals',
  'sink.buffer-flush.max-rows' = '1'
);

INSERT INTO account_totals
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;
