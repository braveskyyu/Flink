-- =====================================================================
-- 04-10 Watermarks and late data: when a window result is emitted, and what happens to events that arrive too late
--   Scenario: hourly transaction count and amount per channel, with events that arrive out of order.
--   Input  (Kafka topic)        : ag10.txn                (transactions, 2 partitions)
--   Output (MongoDB collections): agg.ag10_hourly_volume  (one document per channel per hour)
--                                 agg.ag10_late_txn       (events that came too late for their window)
-- =====================================================================

SET 'pipeline.name' = 'ag10-watermark-late-data';

-- (1) A Kafka partition with no messages holds the watermark back for the whole source (see README).
--     After 10 s without messages, a partition is marked idle and no longer counts.
SET 'table.exec.source.idle-timeout' = '10 s';

-- (2) The watermark: "events up to this time have all arrived". Here it is the largest event_time seen so far
--     minus 5 minutes, so an event may arrive up to 5 minutes out of order and still be counted.
CREATE TABLE txn (
  txn_id      STRING,
  channel     STRING,
  amount      DECIMAL(17, 2),
  event_time  TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' MINUTE
) WITH (
  'connector' = 'kafka', 'topic' = 'ag10.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ag10',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE hourly_volume (
  channel       STRING,
  window_start  TIMESTAMP(3),
  window_end    TIMESTAMP(3),
  txn_count     BIGINT,
  total_amount  DECIMAL(38, 2),
  PRIMARY KEY (channel, window_start) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'agg', 'collection' = 'ag10_hourly_volume'
);

CREATE TABLE late_txn (
  txn_id      STRING,
  channel     STRING,
  amount      DECIMAL(17, 2),
  event_time  TIMESTAMP(3),
  watermark_at_arrival  TIMESTAMP(3),
  PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'agg', 'collection' = 'ag10_late_txn'
);

EXECUTE STATEMENT SET
BEGIN

-- (3) Hourly windows: a window is emitted once, when the watermark passes its end.
--     An event whose window has already been emitted is dropped by the window, without any error.
INSERT INTO hourly_volume
SELECT channel, window_start, window_end, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM TABLE(TUMBLE(TABLE txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
GROUP BY channel, window_start, window_end;

-- (4) Keep the dropped events instead of losing them silently: CURRENT_WATERMARK(event_time) is the watermark
--     at the moment the event is processed. If it has already reached the end of the event's hour, that window
--     has been emitted, and the window above drops the event.
INSERT INTO late_txn
SELECT txn_id, channel, amount, event_time, CURRENT_WATERMARK(event_time) AS watermark_at_arrival
FROM txn
WHERE CURRENT_WATERMARK(event_time) >= FLOOR(event_time TO HOUR) + INTERVAL '1' HOUR;

END;
