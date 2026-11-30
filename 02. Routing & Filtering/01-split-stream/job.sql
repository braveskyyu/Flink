-- =====================================================================
-- 02-01 Split: route one stream into several sub-streams
--   Input  (Kafka topic)        : rf01.txn-all        (all transactions)
--   Output (MongoDB collections): rf.rf01_txn_atm     (channel = ATM)
--                                 rf.rf01_txn_online  (channel = ONLINE)
--                                 rf.rf01_txn_other   (any other channel)
-- =====================================================================

SET 'pipeline.name' = 'rf01-split-stream';

-- (1) Source: all transactions
CREATE TABLE txn_all (
  txn_id      STRING,
  acct_no     STRING,
  channel     STRING,
  amount      DECIMAL(17, 2),
  ccy         STRING,
  event_time  STRING
) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'rf01.txn-all',
  'properties.bootstrap.servers' = 'broker:9092',
  'properties.group.id'          = 'rf01',
  'scan.startup.mode'            = 'earliest-offset',
  'format'                       = 'json'
);

-- (2) Three sinks: one MongoDB collection per sub-stream (MongoDB creates the collection if it does not exist)
--     PRIMARY KEY (txn_id): txn_id becomes the document _id, so a transaction processed twice is still one document
CREATE TABLE txn_atm (
  txn_id STRING, acct_no STRING, channel STRING, amount DECIMAL(17, 2), ccy STRING, event_time STRING,
  PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'rf', 'collection' = 'rf01_txn_atm'
);

CREATE TABLE txn_online (
  txn_id STRING, acct_no STRING, channel STRING, amount DECIMAL(17, 2), ccy STRING, event_time STRING,
  PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'rf', 'collection' = 'rf01_txn_online'
);

CREATE TABLE txn_other (
  txn_id STRING, acct_no STRING, channel STRING, amount DECIMAL(17, 2), ccy STRING, event_time STRING,
  PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'rf', 'collection' = 'rf01_txn_other'
);

-- (3) Split: one job with three INSERTs, each picking its own rows with WHERE
--     STATEMENT SET lets the three INSERTs share one source, so Kafka is read only once
--     The last INSERT is a catch-all (NOT IN / IS NULL) so no transaction is silently dropped
EXECUTE STATEMENT SET
BEGIN

INSERT INTO txn_atm    SELECT * FROM txn_all WHERE channel = 'ATM';

INSERT INTO txn_online SELECT * FROM txn_all WHERE channel = 'ONLINE';

INSERT INTO txn_other  SELECT * FROM txn_all WHERE channel IS NULL OR channel NOT IN ('ATM', 'ONLINE');

END;
