-- =====================================================================
-- 05-07 Idempotent writes: the same transactions written to MongoDB three times, with different keys
--   Input  (Kafka topic)        : ft07.txn            (transactions)
--   Output (MongoDB collections): ft.ft07_txn_append   (no primary key: every row is inserted as a new document)
--                                 ft.ft07_txn_upsert   (primary key txn_id: a row with the same txn_id overwrites the document)
--                                 ft.ft07_txn_uuid_key (primary key generated with UUID(): a new key every time a row is processed)
-- =====================================================================

SET 'pipeline.name' = 'ft07-idempotent-writes';

-- As in 05-01: checkpoint every 30 s; when a task fails, restart up to 10 times, 10 s apart, from the latest checkpoint.
-- The MongoDB sink is at-least-once: after a restart, the rows since the latest checkpoint are written again.
SET 'execution.checkpointing.interval' = '30s';
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '10';
SET 'restart-strategy.fixed-delay.delay' = '10 s';

CREATE TABLE txn (
  txn_id   STRING,
  acct_no  STRING,
  amount   DECIMAL(17, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'ft07.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ft07',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

-- (1) No primary key: append. MongoDB gives every inserted document a new _id, so a row written twice becomes two documents.
CREATE TABLE txn_append (
  txn_id   STRING,
  acct_no  STRING,
  amount   DECIMAL(17, 2)
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'ft', 'collection' = 'ft07_txn_append'
);

-- (2) Primary key from the data: upsert. _id = txn_id, so writing the same row again overwrites the same document
--     with the same values. Writing once or twice gives the same result: the write is idempotent.
CREATE TABLE txn_upsert (
  txn_id   STRING,
  acct_no  STRING,
  amount   DECIMAL(17, 2),
  PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'ft', 'collection' = 'ft07_txn_upsert'
);

-- (3) Primary key generated during processing: also upsert, but UUID() returns a new value every time a row is
--     processed. A row processed again after a restart gets a new key, so it becomes a new document.
CREATE TABLE txn_uuid_key (
  id       STRING,
  txn_id   STRING,
  acct_no  STRING,
  amount   DECIMAL(17, 2),
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'ft', 'collection' = 'ft07_txn_uuid_key'
);

EXECUTE STATEMENT SET
BEGIN
INSERT INTO txn_append   SELECT txn_id, acct_no, amount FROM txn;
INSERT INTO txn_upsert   SELECT txn_id, acct_no, amount FROM txn;
INSERT INTO txn_uuid_key SELECT UUID(), txn_id, acct_no, amount FROM txn;
END;
