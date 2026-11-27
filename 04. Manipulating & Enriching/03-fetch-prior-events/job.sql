-- =====================================================================
-- 04-03 Fetch prior events by key: compare each event with the previous one of the same key
--   Scenario: for every balance update, show the previous balance of the same account and the change,
--             and flag drops of more than 50%.
--   Input  (Kafka topic)       : me03.balance                (balance updates)
--   Output (MongoDB collection): me.me03_balance_change      (one document per update, with the previous balance)
-- =====================================================================

SET 'pipeline.name' = 'me03-fetch-prior-events';

-- LAG needs rows ordered by a time attribute, so event_time has a watermark
CREATE TABLE balance (
  update_id   STRING,
  acct_no     STRING,
  balance     DECIMAL(17, 2),
  event_time  TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka', 'topic' = 'me03.balance',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'me03',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE balance_change (
  update_id     STRING,
  acct_no       STRING,
  event_time    TIMESTAMP(3),
  balance       DECIMAL(17, 2),
  prev_balance  DECIMAL(17, 2),
  change        DECIMAL(17, 2),
  big_drop      BOOLEAN,
  PRIMARY KEY (update_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'me', 'collection' = 'me03_balance_change'
);

-- Inner query: LAG(balance) OVER w = the balance of the previous row in the same window,
--   where w = rows of the same account (PARTITION BY acct_no) ordered by event time.
--   The first update of an account has no previous row, so prev_balance is NULL.
-- Outer query: a LAG result cannot be used in WHERE / CASE of the same SELECT, so the flag is
--   calculated one level up, on the inner query's columns.
INSERT INTO balance_change
SELECT
  update_id, acct_no, event_time, balance, prev_balance,
  balance - prev_balance                                  AS change,
  COALESCE(balance < prev_balance * 0.5, FALSE)           AS big_drop
FROM (
  SELECT
    update_id, acct_no, CAST(event_time AS TIMESTAMP(3)) AS event_time, balance,
    LAG(balance) OVER w AS prev_balance
  FROM balance
  WINDOW w AS (PARTITION BY acct_no ORDER BY event_time)
);
