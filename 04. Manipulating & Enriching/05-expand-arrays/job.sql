-- =====================================================================
-- 04-05 Expand arrays into rows: one output row per array element
--   Scenario: a loan message carries all its tranches in an array; downstream wants one document per tranche.
--   Input  (Kafka topic)       : me05.loan            (one message per loan, tranches as an array)
--   Output (MongoDB collection): me.me05_tranche      (one document per loan tranche)
-- =====================================================================

SET 'pipeline.name' = 'me05-expand-arrays';

-- A JSON array of objects is read as ARRAY<ROW<...>>
CREATE TABLE loan (
  loan_no      STRING,
  customer_id  STRING,
  tranches     ARRAY<ROW<tranche_no STRING, amount DECIMAL(17, 2), status STRING>>
) WITH (
  'connector' = 'kafka', 'topic' = 'me05.loan',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'me05',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE tranche (
  loan_no      STRING,
  tranche_no   STRING,
  customer_id  STRING,
  amount       DECIMAL(17, 2),
  status       STRING,
  PRIMARY KEY (loan_no, tranche_no) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'me', 'collection' = 'me05_tranche'
);

-- CROSS JOIN UNNEST(l.tranches) AS t (...) joins each loan row with every element of its own array,
-- so a loan with 3 tranches becomes 3 rows; the alias list names the fields of each element.
-- A loan with an empty array produces no rows at all with CROSS JOIN.
INSERT INTO tranche
SELECT l.loan_no, t.tranche_no, l.customer_id, t.amount, t.status
FROM loan AS l
CROSS JOIN UNNEST(l.tranches) AS t (tranche_no, amount, status);
