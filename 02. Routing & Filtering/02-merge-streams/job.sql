-- =====================================================================
-- 02-02 Merge: combine several differently-shaped streams into one unified stream
--   Input  (Kafka topics)      : rf02.txn-deposit   (deposit transactions, fields acct_no / txn_amt)
--                                rf02.txn-time-deposit   (time-deposit transactions, fields td_no / amount)
--                                rf02.txn-loan   (loan repayments, fields loan_no / repay_amt)
--   Output (MongoDB collection): rf.rf02_txn_unified (unified fields: source_system / account_no / amount / ...)
-- =====================================================================

SET 'pipeline.name' = 'rf02-merge-streams';

-- (1) Three sources with different field names (simulating three different core systems)
CREATE TABLE txn_deposit (
  acct_no     STRING,
  txn_amt     DECIMAL(17, 2),
  ccy         STRING,
  txn_code    STRING,
  event_time  STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'rf02.txn-deposit',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'rf02',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE txn_time_deposit (
  td_no       STRING,
  amount      DECIMAL(17, 2),
  ccy         STRING,
  action      STRING,
  event_time  STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'rf02.txn-time-deposit',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'rf02',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE txn_loan (
  loan_no     STRING,
  repay_amt   DECIMAL(17, 2),
  event_time  STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'rf02.txn-loan',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'rf02',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

-- (2) Sink: the unified format
--     The primary key combines three fields: account numbers may collide across systems, so source_system is included;
--     one account has many transactions, so event_time is included as well.
--     A multi-field primary key becomes a nested _id in MongoDB: {source_system: ..., account_no: ..., event_time: ...}
CREATE TABLE txn_unified (
  source_system  STRING,
  account_no     STRING,
  amount         DECIMAL(17, 2),
  ccy            STRING,
  txn_type       STRING,
  event_time     STRING,
  PRIMARY KEY (source_system, account_no, event_time) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'rf', 'collection' = 'rf02_txn_unified'
);

-- (3) Merge: each SELECT maps its own fields to the unified format, then UNION ALL appends them together
--     UNION ALL requires every SELECT to have the same number, order and types of columns
--     'DEPOSIT' AS source_system adds a constant column that records which system the row came from
--     Loan repayment messages carry no currency or transaction type, so constants fill them in
INSERT INTO txn_unified
SELECT 'DEPOSIT' AS source_system, acct_no AS account_no, txn_amt AS amount, ccy, txn_code AS txn_type, event_time
FROM txn_deposit
UNION ALL
SELECT 'TIME_DEPOSIT', td_no, amount, ccy, action, event_time
FROM txn_time_deposit
UNION ALL
SELECT 'LOAN', loan_no, repay_amt, 'SGD', 'REPAYMENT', event_time
FROM txn_loan;
