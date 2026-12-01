-- =====================================================================
-- 05-06 End-to-end exactly-once: the same output written to Kafka twice, at-least-once and exactly-once
--   Input  (Kafka topic) : ft06.txn                   (transactions)
--   Output (Kafka topics): ft06.txn-checked-alo       (at-least-once: may contain duplicates after a failure)
--                          ft06.txn-checked-eo        (exactly-once: Kafka transactions, committed on each checkpoint)
-- =====================================================================

SET 'pipeline.name' = 'ft06-end-to-end-exactly-once';

-- The exactly-once sink commits its Kafka transaction when a checkpoint completes, so this is also
-- how long it takes until consumers see the output.
SET 'execution.checkpointing.interval' = '30s';

-- As in 05-01: when a task fails, restart up to 10 times, 10 seconds apart, from the latest checkpoint.
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '10';
SET 'restart-strategy.fixed-delay.delay' = '10 s';

CREATE TABLE txn (
  txn_id   STRING,
  acct_no  STRING,
  amount   DECIMAL(17, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'ft06.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ft06',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

-- (1) At-least-once: every record is sent to Kafka right away. After a restart, the records since the
--     last checkpoint are processed and sent again, so they can appear twice.
CREATE TABLE txn_checked_alo (
  txn_id      STRING,
  acct_no     STRING,
  amount      DECIMAL(17, 2),
  large_txn   BOOLEAN
) WITH (
  'connector' = 'kafka', 'topic' = 'ft06.txn-checked-alo',
  'properties.bootstrap.servers' = 'broker:9092',
  'format' = 'json', 'json.encode.decimal-as-plain-number' = 'true',   -- write 120 instead of 1.2E+2
  'sink.delivery-guarantee' = 'at-least-once'
);

-- (2) Exactly-once: records are written inside a Kafka transaction, which is committed only when the
--     checkpoint completes. After a failure, the open transaction is aborted, so the replayed records
--     appear once. Consumers must read with isolation.level = read_committed.
CREATE TABLE txn_checked_eo (
  txn_id      STRING,
  acct_no     STRING,
  amount      DECIMAL(17, 2),
  large_txn   BOOLEAN
) WITH (
  'connector' = 'kafka', 'topic' = 'ft06.txn-checked-eo',
  'properties.bootstrap.servers' = 'broker:9092',
  'format' = 'json', 'json.encode.decimal-as-plain-number' = 'true',   -- write 120 instead of 1.2E+2
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = 'ft06-eo',             -- must be unique per job on the Kafka cluster
  'properties.transaction.timeout.ms' = '900000'          -- 15 min; must not be more than the broker's transaction.max.timeout.ms (see README)
);

EXECUTE STATEMENT SET
BEGIN
INSERT INTO txn_checked_alo SELECT txn_id, acct_no, amount, amount >= 10000 FROM txn;
INSERT INTO txn_checked_eo  SELECT txn_id, acct_no, amount, amount >= 10000 FROM txn;
END;
