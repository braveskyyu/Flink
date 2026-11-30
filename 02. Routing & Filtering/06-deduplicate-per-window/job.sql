-- =====================================================================
-- 02-06 Deduplicate per time window
--   Scenario: whenever a balance check finds an account below its minimum, a "low balance" alert is produced.
--             To avoid spamming customers, each account is notified at most once per hour.
--   Input  (Kafka topic)       : rf06.low-balance             (every alert produced by the checks)
--   Output (MongoDB collection): rf.rf06_low_balance_notify   (only the first alert per account per hour)
-- =====================================================================

SET 'pipeline.name' = 'rf06-deduplicate-per-window';

CREATE TABLE low_balance (
  acct_no     STRING,
  balance     DECIMAL(17, 2),
  event_time  TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka', 'topic' = 'rf06.low-balance',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'rf06',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

-- Primary key (acct_no, window_start): one document per account per window
CREATE TABLE low_balance_notify (
  acct_no       STRING,
  balance       DECIMAL(17, 2),
  event_time    TIMESTAMP(3),
  window_start  TIMESTAMP(3),
  window_end    TIMESTAMP(3),
  PRIMARY KEY (acct_no, window_start) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'rf', 'collection' = 'rf06_low_balance_notify'
);

-- Window deduplication = a window function + deduplication
--   TABLE(TUMBLE(TABLE low_balance, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
--     assigns every row to its 1-hour tumbling window (10:00-11:00, 11:00-12:00, ...)
--     and adds two columns, window_start and window_end
--   ROW_NUMBER() OVER (PARTITION BY window_start, window_end, acct_no ORDER BY event_time ASC)
--     ranks rows by time within the same window and account; rn = 1 is the first alert in that hour
-- Unlike regular deduplication, results are emitted only when the window closes (the watermark passes window_end),
-- but each window's state is cleaned up afterwards, so state does not grow forever
INSERT INTO low_balance_notify
SELECT acct_no, balance, event_time, window_start, window_end
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY window_start, window_end, acct_no ORDER BY event_time ASC) AS rn
  FROM TABLE(TUMBLE(TABLE low_balance, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
)
WHERE rn = 1;
