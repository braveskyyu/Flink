-- =====================================================================
-- 01-02 Key ordering and dedup: message key for ordering + deduplication by version (stop old data overwriting new data)
--   Input  (Kafka topic)        : loan-account-v2 (message key = account number)
--   Output (MongoDB collections): bank.loan_account_naive  - no dedup, the last message processed wins (as in 01-01)
--                                 bank.loan_account_v2     - dedup by version, only the newest version is kept
-- One job writes both collections so they can be compared.
-- =====================================================================

SET 'pipeline.name' = 'example-01-key-ordering-and-dedup';
SET 'execution.checkpointing.interval' = '10s';

-- (1) Source table
--     The message value is JSON and carries a version (higher = newer)
--     key.format / key.fields: also read the Kafka message key (the account number) into the msg_key column
--     partition / offset are Kafka metadata columns, read only to see which partition each message is in
CREATE TABLE loan_account_kafka_v2 (
  msg_key          STRING,
  acct_no          STRING,
  customer_id      STRING,
  ccy              STRING,
  outstanding_bal  DECIMAL(17, 2),
  status           STRING,
  version          BIGINT,
  updated_at       STRING,
  kafka_partition  INT    METADATA FROM 'partition' VIRTUAL,
  kafka_offset     BIGINT METADATA FROM 'offset'    VIRTUAL
) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'loan-account-v2',
  'properties.bootstrap.servers' = 'broker:9092',
  'properties.group.id'          = 'example-01-dedup',
  'scan.startup.mode'            = 'earliest-offset',
  'key.format'                   = 'raw',
  'key.fields'                   = 'msg_key',
  'value.format'                 = 'json',
  'value.fields-include'         = 'EXCEPT_KEY',
  'value.json.ignore-parse-errors' = 'true'
);

-- (2) Sink table A: no deduplication (the control group)
CREATE TABLE loan_account_naive (
  acct_no          STRING,
  outstanding_bal  DECIMAL(17, 2),
  version          BIGINT,
  updated_at       STRING,
  kafka_partition  INT,
  kafka_offset     BIGINT,
  PRIMARY KEY (acct_no) NOT ENFORCED
) WITH (
  'connector'  = 'mongodb',
  'uri'        = 'mongodb://mongo:27017',
  'database'   = 'bank',
  'collection' = 'loan_account_naive'
);

-- (3) Sink table B: deduplicated by version
CREATE TABLE loan_account_v2 (
  acct_no          STRING,
  customer_id      STRING,
  ccy              STRING,
  outstanding_bal  DECIMAL(17, 2),
  status           STRING,
  version          BIGINT,
  updated_at       STRING,
  PRIMARY KEY (acct_no) NOT ENFORCED
) WITH (
  'connector'  = 'mongodb',
  'uri'        = 'mongodb://mongo:27017',
  'database'   = 'bank',
  'collection' = 'loan_account_v2'
);

-- (4) One job, two INSERTs (STATEMENT SET), sharing one Kafka source
--
--     INSERT A: write every message as it comes; the last one processed overwrites the earlier ones
--
--     INSERT B: the deduplication pattern (Flink calls it Top-N, here N = 1)
--       ROW_NUMBER() OVER (PARTITION BY acct_no ORDER BY version DESC)
--         = group by account, rank by version from highest to lowest
--       WHERE rn = 1
--         = per account keep only the top-ranked row, i.e. the highest version
--       Flink keeps the current highest version per account in state:
--         a higher version arrives -> new result emitted, MongoDB updated
--         a lower or equal version arrives (late / duplicate) -> the top row is unchanged, nothing is emitted
EXECUTE STATEMENT SET
BEGIN

INSERT INTO loan_account_naive
SELECT acct_no, outstanding_bal, version, updated_at, kafka_partition, kafka_offset
FROM loan_account_kafka_v2;

INSERT INTO loan_account_v2
SELECT acct_no, customer_id, ccy, outstanding_bal, status, version, updated_at
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY acct_no ORDER BY version DESC) AS rn
  FROM loan_account_kafka_v2
)
WHERE rn = 1;

END;
