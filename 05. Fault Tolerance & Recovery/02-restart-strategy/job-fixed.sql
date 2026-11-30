-- =====================================================================
-- 05-02 Restart strategy, fixed version: bad messages go to a "dead letter" collection instead of failing the job
--   Input  (Kafka topic)        : ft02.txn
--   Output (MongoDB collections): ft.ft02_account_totals_fixed  (totals from the valid transactions)
--                                 ft.ft02_bad_txn               (the messages that could not be parsed)
-- =====================================================================

SET 'pipeline.name' = 'ft02-restart-strategy-fixed';
SET 'execution.checkpointing.interval' = '10s';
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '3';
SET 'restart-strategy.fixed-delay.delay' = '5 s';

CREATE TABLE txn (
  txn_id   STRING,
  acct_no  STRING,
  amount   STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'ft02.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ft02-fixed',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE account_totals (
  acct_no       STRING,
  txn_count     BIGINT,
  total_amount  DECIMAL(38, 2),
  PRIMARY KEY (acct_no) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'ft', 'collection' = 'ft02_account_totals_fixed'
);

CREATE TABLE bad_txn (
  txn_id   STRING,
  acct_no  STRING,
  amount   STRING,
  reason   STRING,
  PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'ft', 'collection' = 'ft02_bad_txn'
);

-- (1) TRY_CAST returns NULL instead of throwing an error when the text is not a number.
--     A view adds the parsed amount once, so both INSERTs below can use it.
CREATE TEMPORARY VIEW txn_parsed AS
SELECT txn_id, acct_no, amount, TRY_CAST(amount AS DECIMAL(17, 2)) AS amount_num
FROM txn;

-- (2) Valid transactions are aggregated; invalid ones go to the dead letter collection for someone to check
EXECUTE STATEMENT SET
BEGIN

INSERT INTO account_totals
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount_num) AS total_amount
FROM txn_parsed
WHERE amount_num IS NOT NULL
GROUP BY acct_no;

INSERT INTO bad_txn
SELECT txn_id, acct_no, amount, 'amount is not a number' AS reason
FROM txn_parsed
WHERE amount_num IS NULL;

END;
