-- =====================================================================
-- 03-03 Interval join: join two streams on a key, with timestamps inside a time range
--   Input  (Kafka topics)      : rf03.disb-request   (loan disbursement requests)
--                                rf03.disb-confirm   (disbursement confirmations)
--   Output (MongoDB collection): rf.rf03_disb_matched (disbursements confirmed within 30 minutes of the request)
-- =====================================================================

SET 'pipeline.name' = 'rf03-interval-join';

-- (1) Both sources define an event-time column and a watermark
--     request_time TIMESTAMP(3): parsed from the JSON string "2026-11-26 10:00:00"
--     WATERMARK FOR request_time AS request_time - INTERVAL '5' SECOND:
--       request_time is the event time, and events may arrive up to 5 seconds out of order
--     The interval join uses the watermark to decide when old rows can no longer match and can be dropped from state
CREATE TABLE disb_request (
  request_id    STRING,
  loan_no       STRING,
  amount        DECIMAL(17, 2),
  request_time  TIMESTAMP(3),
  WATERMARK FOR request_time AS request_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka', 'topic' = 'rf03.disb-request',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'rf03',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE disb_confirm (
  confirm_id    STRING,
  request_id    STRING,
  status        STRING,
  confirm_time  TIMESTAMP(3),
  WATERMARK FOR confirm_time AS confirm_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka', 'topic' = 'rf03.disb-confirm',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'rf03',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

-- (2) Sink
CREATE TABLE disb_matched (
  request_id          STRING,
  loan_no             STRING,
  amount              DECIMAL(17, 2),
  status              STRING,
  request_time        TIMESTAMP(3),
  confirm_time        TIMESTAMP(3),
  minutes_to_confirm  INT,
  PRIMARY KEY (request_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'rf', 'collection' = 'rf03_disb_matched'
);

-- (3) Interval join
--     r.request_id = c.request_id                        : the regular join condition
--     c.confirm_time BETWEEN r.request_time
--                        AND r.request_time + 30 minutes : the time-range condition that makes it an "interval" join
--     With a time range, Flink only keeps recent rows in state and cleans up older ones automatically;
--     a regular join (no time condition) must keep every row from both sides forever
--     TIMESTAMPDIFF(MINUTE, a, b): number of minutes between two timestamps
--     CAST(c.confirm_time AS TIMESTAMP(3)): after the join both time columns are still event-time attributes,
--       and a sink accepts only one, so one of them is converted to a plain timestamp
INSERT INTO disb_matched
SELECT
  r.request_id,
  r.loan_no,
  r.amount,
  c.status,
  r.request_time,
  CAST(c.confirm_time AS TIMESTAMP(3)) AS confirm_time,
  TIMESTAMPDIFF(MINUTE, r.request_time, c.confirm_time) AS minutes_to_confirm
FROM disb_request r
JOIN disb_confirm c
  ON r.request_id = c.request_id
 AND c.confirm_time BETWEEN r.request_time AND r.request_time + INTERVAL '30' MINUTE;
