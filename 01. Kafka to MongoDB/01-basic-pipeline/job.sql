-- =====================================================================
-- 01-01 Basic pipeline: read JSON from a Kafka topic with Flink SQL and write it to MongoDB
--   Input  (Kafka topic)       : loan-account
--   Output (MongoDB collection): bank.loan_account
-- =====================================================================

-- (1) Job settings: job name, and a checkpoint every 10 seconds
SET 'pipeline.name' = 'example-01-kafka-to-mongodb';
SET 'execution.checkpointing.interval' = '10s';

-- (2) Source table: describes what the Kafka messages look like
--     Creating the table reads no data; it only registers where to read from and how to parse it
--     scan.startup.mode = earliest-offset : start from the earliest message in the topic
--     json.ignore-parse-errors = true     : skip messages that cannot be parsed (silently dropped)
CREATE TABLE loan_account_kafka (
  acct_no          STRING,
  customer_id      STRING,
  loan_type        STRING,
  ccy              STRING,
  principal_amt    DECIMAL(17, 2),
  outstanding_bal  DECIMAL(17, 2),
  status           STRING,
  updated_at       STRING
) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'loan-account',
  'properties.bootstrap.servers' = 'broker:9092',
  'properties.group.id'          = 'example-01',
  'scan.startup.mode'            = 'earliest-offset',
  'format'                       = 'json',
  'json.ignore-parse-errors'     = 'true'
);

-- (3) Sink table: describes the target MongoDB collection
--     PRIMARY KEY means upsert mode: one document per acct_no, and a newer message overwrites the older one
--     The value of the key field acct_no becomes the MongoDB document _id
--     repaid_amt is not in the Kafka message; Flink calculates it
CREATE TABLE loan_account_mongo (
  acct_no          STRING,
  customer_id      STRING,
  loan_type        STRING,
  ccy              STRING,
  principal_amt    DECIMAL(17, 2),
  outstanding_bal  DECIMAL(17, 2),
  repaid_amt       DECIMAL(17, 2),
  status           STRING,
  updated_at       STRING,
  PRIMARY KEY (acct_no) NOT ENFORCED
) WITH (
  'connector'  = 'mongodb',
  'uri'        = 'mongodb://mongo:27017',
  'database'   = 'bank',
  'collection' = 'loan_account'
);

-- (4) The actual job: read from Kafka -> filter / transform -> write to MongoDB
--     This INSERT is submitted to the Flink cluster and becomes a continuously running streaming job
--     Transform: upper-case loan_type; calculate repaid_amt = principal_amt - outstanding_bal
--     Filter: drop rows without an account number, and test data (status = 'TEST')
INSERT INTO loan_account_mongo
SELECT
  acct_no,
  customer_id,
  UPPER(loan_type)                AS loan_type,
  ccy,
  principal_amt,
  outstanding_bal,
  principal_amt - outstanding_bal AS repaid_amt,
  status,
  updated_at
FROM loan_account_kafka
WHERE acct_no IS NOT NULL
  AND status <> 'TEST';
