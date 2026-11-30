-- =====================================================================
-- 03-06 UDF: call your own Java function from Flink SQL
--   Scenario: mask account and mobile numbers before customer data is stored for a downstream system.
--   Input  (Kafka topic)       : me06.customer          (customer records with full numbers)
--   Output (MongoDB collection): me.me06_customer_masked (numbers masked by the UDF)
-- Build udf/target/mask-udf.jar first (see the README).
-- =====================================================================

-- (1) Load the jar with the UDF class and register the function under a SQL name
ADD JAR '/examples/03. Manipulating & Enriching/06-udf/udf/target/mask-udf.jar';
CREATE TEMPORARY FUNCTION mask_account AS 'com.example.udf.MaskAccount';

SET 'pipeline.name' = 'me06-udf';

-- (2) Source and sink
CREATE TABLE customer (
  customer_id  STRING,
  name         STRING,
  acct_no      STRING,
  mobile       STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'me06.customer',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'me06',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE customer_masked (
  customer_id     STRING,
  name            STRING,
  acct_no_masked  STRING,
  mobile_masked   STRING,
  PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'me', 'collection' = 'me06_customer_masked'
);

-- (3) Use the UDF like any built-in function
INSERT INTO customer_masked
SELECT
  customer_id,
  name,
  mask_account(acct_no, 4) AS acct_no_masked,
  mask_account(mobile, 3)  AS mobile_masked
FROM customer;
