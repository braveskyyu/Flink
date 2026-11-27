-- =====================================================================
-- 05-01 Count events by key: a continuously updated count per account
--   Input  (Kafka topic)       : ag01.txn              (transactions)
--   Output (MongoDB collection): agg.ag01_txn_count    (one document per account, updated as transactions arrive)
-- =====================================================================

SET 'pipeline.name' = 'ag01-count-by-key';

CREATE TABLE txn (
  txn_id   STRING,
  acct_no  STRING,
  amount   DECIMAL(17, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'ag01.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ag01',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

-- The result changes with every new transaction, so the sink needs a primary key (upsert)
CREATE TABLE txn_count (
  acct_no       STRING,
  txn_count     BIGINT,
  total_amount  DECIMAL(38, 2),
  PRIMARY KEY (acct_no) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'agg', 'collection' = 'ag01_txn_count'
);

-- A plain GROUP BY on a stream never "finishes": Flink keeps the running count and sum per account in state
-- and emits an updated row for that account every time one of its transactions arrives.
-- COUNT(*) counts rows; COUNT(column) would count only non-NULL values of that column.
INSERT INTO txn_count
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;
