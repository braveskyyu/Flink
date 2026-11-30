-- =====================================================================
-- 01-03 CDC with debezium-json: apply database changes (insert / update / delete) to MongoDB
--   Input  (Kafka topic)        : lnsdb.LNS.LOAN_ACCOUNT  (change events written by Debezium; key = account number)
--   Output (MongoDB collections): bank.loan_account_cdc         - a replica of the source table (deletes are applied too)
--                                 bank.loan_type_summary_cdc    - count and total balance per loan type, kept correct on update and delete
-- =====================================================================

SET 'pipeline.name' = 'example-01-cdc-debezium-json';
SET 'execution.checkpointing.interval' = '10s';

-- (1) Source table: each Kafka message is one Debezium change event
--     'format' = 'debezium-json' unpacks the envelope {"before": ..., "after": ..., "op": ...}
--     and turns it into changelog rows: op r / c -> INSERT, u -> UPDATE (old row out, new row in), d -> DELETE
--     The columns describe the table row (the content of "before" / "after"), not the envelope
CREATE TABLE loan_account_cdc (
  acct_no          STRING,
  customer_id      STRING,
  loan_type        STRING,
  outstanding_bal  DECIMAL(17, 2),
  status           STRING
) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'lnsdb.LNS.LOAN_ACCOUNT',
  'properties.bootstrap.servers' = 'broker:9092',
  'properties.group.id'          = 'example-01-cdc',
  'scan.startup.mode'            = 'earliest-offset',
  'format'                       = 'debezium-json'
);

-- (2) Sink 1: a replica of the source table, one document per account
--     With a primary key the MongoDB sink runs in upsert mode: INSERT / UPDATE write the document, DELETE removes it
CREATE TABLE loan_account_replica (
  acct_no          STRING,
  customer_id      STRING,
  loan_type        STRING,
  outstanding_bal  DECIMAL(17, 2),
  status           STRING,
  PRIMARY KEY (acct_no) NOT ENFORCED
) WITH (
  'connector'  = 'mongodb',
  'uri'        = 'mongodb://mongo:27017',
  'database'   = 'bank',
  'collection' = 'loan_account_cdc'
);

-- (3) Sink 2: count and total balance per loan type
CREATE TABLE loan_type_summary (
  loan_type        STRING,
  loan_count       BIGINT,
  total_bal        DECIMAL(38, 2),
  PRIMARY KEY (loan_type) NOT ENFORCED
) WITH (
  'connector'  = 'mongodb',
  'uri'        = 'mongodb://mongo:27017',
  'database'   = 'bank',
  'collection' = 'loan_type_summary_cdc'
);

-- (4) One job, two outputs, sharing one Kafka source
EXECUTE STATEMENT SET
BEGIN

-- Replica: just pass every change through
INSERT INTO loan_account_replica
SELECT acct_no, customer_id, loan_type, outstanding_bal, status
FROM loan_account_cdc;

-- Summary: because the source is a changelog, an UPDATE first takes the old balance out of the sum
-- and then adds the new one, and a DELETE takes the account out of the count and the sum.
-- When the last account of a loan type is deleted, the group disappears and its document is deleted.
INSERT INTO loan_type_summary
SELECT loan_type, COUNT(*) AS loan_count, SUM(outstanding_bal) AS total_bal
FROM loan_account_cdc
GROUP BY loan_type;

END;
