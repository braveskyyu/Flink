-- =====================================================================
-- 05-01 Checkpoint and automatic restart: the job survives a TaskManager crash without losing or double-counting data
--   Input  (Kafka topic)       : ft01.txn                  (transactions)
--   Output (MongoDB collection): ft.ft01_account_totals    (one document per account: count and total)
-- =====================================================================

SET 'pipeline.name' = 'ft01-checkpoint-auto-restart';

-- (1) Checkpoint every 30 seconds.
--     A checkpoint is a consistent snapshot of the whole job: the Kafka offsets the source has read up to,
--     plus the state of every operator (here: the running count and total per account).
--     It is written to state.checkpoints.dir (file:///tmp/flink-checkpoints, a Docker volume shared by the JobManager and TaskManager).
SET 'execution.checkpointing.interval' = '30s';

-- (2) Restart strategy: when a task fails, restart the job up to 10 times, waiting 10 seconds between attempts.
--     Each restart goes back to the latest completed checkpoint.
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '10';
SET 'restart-strategy.fixed-delay.delay' = '10 s';

CREATE TABLE txn (
  txn_id   STRING,
  acct_no  STRING,
  amount   DECIMAL(17, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'ft01.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ft01',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

-- Upsert sink: writing the same account twice simply overwrites the document.
-- That makes the writes idempotent, so messages that are replayed after a restart do no harm.
CREATE TABLE account_totals (
  acct_no       STRING,
  txn_count     BIGINT,
  total_amount  DECIMAL(38, 2),
  PRIMARY KEY (acct_no) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'ft', 'collection' = 'ft01_account_totals'
);

-- (3) A stateful query: the running count and total per account live in Flink state and are saved in every checkpoint
INSERT INTO account_totals
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;
