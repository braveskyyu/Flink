-- =====================================================================
-- 04-09 State TTL: let Flink forget keys that have not been updated for a while
--   Input  (Kafka topic)        : ag09.txn                  (transactions)
--   Output (MongoDB collections): agg.ag09_txn_count        - no TTL: state is kept for every account forever
--                                 agg.ag09_txn_count_ttl    - TTL 30 s: an account's state is dropped after 30 s without updates
-- One job writes both collections so they can be compared.
-- =====================================================================

SET 'pipeline.name' = 'ag09-state-ttl';

-- For a whole job you would normally set one TTL for every stateful operator:
--   SET 'table.exec.state.ttl' = '1 d';
-- This job instead sets the TTL on one query only, with the STATE_TTL hint below, so the two results can be compared.

CREATE TABLE txn (
  txn_id   STRING,
  acct_no  STRING,
  amount   DECIMAL(17, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'ag09.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ag09',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE txn_count (
  acct_no       STRING,
  txn_count     BIGINT,
  total_amount  DECIMAL(38, 2),
  PRIMARY KEY (acct_no) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'agg', 'collection' = 'ag09_txn_count'
);

CREATE TABLE txn_count_ttl (
  acct_no       STRING,
  txn_count     BIGINT,
  total_amount  DECIMAL(38, 2),
  PRIMARY KEY (acct_no) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'agg', 'collection' = 'ag09_txn_count_ttl'
);

EXECUTE STATEMENT SET
BEGIN

-- No TTL: the running count and sum of every account stay in state forever
INSERT INTO txn_count
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;

-- TTL 30 s: an account's count and sum are dropped from state when the account has had no new transaction for 30 s.
-- The next transaction for that account then starts again from zero.
-- The TTL is measured in processing time (the wall clock of the Flink cluster), not in event time.
INSERT INTO txn_count_ttl
SELECT /*+ STATE_TTL('txn' = '30s') */ acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;

END;
