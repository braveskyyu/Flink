-- =====================================================================
-- 05-05 Test data generator: writes 5,000 transactions per second to the Kafka topic ft05.txn, until you cancel it.
--   The datagen connector is built into Flink; it creates random rows from the rules in its WITH clause.
-- =====================================================================

SET 'pipeline.name' = 'ft05-generator';

CREATE TEMPORARY TABLE gen (
  txn_id   STRING,
  acct     INT,
  amount   DOUBLE
) WITH (
  'connector' = 'datagen',
  'rows-per-second' = '5000',
  'fields.txn_id.length' = '12',                         -- random 12-character ID
  'fields.acct.min' = '1', 'fields.acct.max' = '1000',   -- 1,000 accounts
  'fields.amount.min' = '1', 'fields.amount.max' = '5000'
);

CREATE TEMPORARY TABLE txn_out (
  txn_id   STRING,
  acct_no  STRING,
  amount   DECIMAL(17, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'ft05.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'format' = 'json'
);

INSERT INTO txn_out
SELECT txn_id, CONCAT('A', LPAD(CAST(acct AS STRING), 4, '0')), CAST(amount AS DECIMAL(17, 2))
FROM gen;
