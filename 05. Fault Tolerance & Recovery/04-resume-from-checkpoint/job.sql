-- =====================================================================
-- 05-04 Resume from a retained checkpoint: recover a job after the JobManager itself crashed
--   Input  (Kafka topic)       : ft04.txn                  (transactions)
--   Output (MongoDB collection): ft.ft04_account_totals    (one document per account: count and total)
--
-- To resume from a checkpoint, submit this same file with the checkpoint path, for example:
--   bin/sql-client.sh -D "execution.savepoint.path=file:/tmp/flink-checkpoints/<job id>/chk-<n>" -f job.sql
-- =====================================================================

SET 'pipeline.name' = 'ft04-resume-from-checkpoint';
SET 'execution.checkpointing.interval' = '10s';

-- (1) Keep the checkpoint files when the job is cancelled (by default Flink deletes them).
--     Checkpoints are also left on disk when the JobManager crashes, so they can be used to resume the job by hand.
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';

CREATE TABLE txn (
  txn_id   STRING,
  acct_no  STRING,
  amount   DECIMAL(17, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'ft04.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ft04',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE account_totals (
  acct_no       STRING,
  txn_count     BIGINT,
  total_amount  DECIMAL(38, 2),
  PRIMARY KEY (acct_no) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'ft', 'collection' = 'ft04_account_totals'
);

INSERT INTO account_totals
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;
