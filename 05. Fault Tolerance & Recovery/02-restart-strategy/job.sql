-- =====================================================================
-- 05-02 Restart strategy: one bad message ("poison message") makes the job fail again and again until it gives up
--   Input  (Kafka topic)       : ft02.txn                  (transactions; the amount arrives as text)
--   Output (MongoDB collection): ft.ft02_account_totals    (one document per account: count and total)
-- =====================================================================

SET 'pipeline.name' = 'ft02-restart-strategy';
SET 'execution.checkpointing.interval' = '10s';

-- (1) Restart strategy: at most 3 restarts, 5 seconds apart. After the 3rd failed restart the job is marked FAILED.
--     Other choices: 'exponential-delay' (the default when checkpointing is on: waits longer after each failure)
--     and 'failure-rate' (gives up when there are too many failures within a time interval).
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '3';
SET 'restart-strategy.fixed-delay.delay' = '5 s';

CREATE TABLE txn (
  txn_id   STRING,
  acct_no  STRING,
  amount   STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'ft02.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ft02',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE account_totals (
  acct_no       STRING,
  txn_count     BIGINT,
  total_amount  DECIMAL(38, 2),
  PRIMARY KEY (acct_no) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'ft', 'collection' = 'ft02_account_totals'
);

-- (2) CAST throws an error when the text is not a number ("12x.50").
--     The task fails, Flink restarts the job from the last checkpoint, reads the same message again and fails again.
--     A restart cannot fix bad data: it only helps with temporary problems (a lost machine, a network glitch).
INSERT INTO account_totals
SELECT acct_no, COUNT(*) AS txn_count, SUM(CAST(amount AS DECIMAL(17, 2))) AS total_amount
FROM txn
GROUP BY acct_no;
