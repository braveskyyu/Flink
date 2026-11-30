-- =====================================================================
-- 05-03 Savepoint: stop a job on purpose (e.g. for an upgrade) and resume it later without losing its state
--   Input  (Kafka topic)       : ft03.txn                  (transactions)
--   Output (MongoDB collection): ft.ft03_account_totals    (one document per account: count and total)
--
-- To resume from a savepoint, submit this same file with the savepoint path, for example:
--   bin/sql-client.sh -D "execution.savepoint.path=file:/tmp/flink-savepoints/savepoint-xxxx" -f job.sql
-- =====================================================================

SET 'pipeline.name' = 'ft03-savepoint-stop-resume';
SET 'execution.checkpointing.interval' = '10s';

-- (1) The source starts from the offsets this consumer group last committed to Kafka
--     (Flink commits them after each completed checkpoint). With no committed offset yet, it starts from the earliest message.
--     Note: when the job is restored from a savepoint, Flink ignores this and uses the offsets stored in the savepoint.
CREATE TABLE txn (
  txn_id   STRING,
  acct_no  STRING,
  amount   DECIMAL(17, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'ft03.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ft03',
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
  'database' = 'ft', 'collection' = 'ft03_account_totals'
);

-- (2) The running count and total per account are state. A savepoint stores them, together with the Kafka offsets.
INSERT INTO account_totals
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;
