-- =====================================================================
-- 04-02 Handle timestamps: convert the different time formats found in source systems
--   Input  (Kafka topic)       : me02.txn               (each message carries the same moment in two formats)
--   Output (MongoDB collection): me.me02_txn_times      (converted and derived time fields)
-- Formats in the input:
--   epoch_ms             : milliseconds since 1970-01-01 UTC, e.g. 1795656615000
--   as400_date / _time   : AS400-style CYYMMDD + HHMMSS strings, e.g. "1261126" + "93015"
--                          (C = century: 0 = 19xx, 1 = 20xx, so year = 1900 + CYY)
-- =====================================================================

SET 'pipeline.name' = 'me02-handle-timestamps';

-- TIMESTAMP_LTZ values are shown and converted in this session time zone
SET 'table.local-time-zone' = 'Asia/Singapore';

-- Computed columns turn the raw fields into timestamps while reading:
--   TO_TIMESTAMP_LTZ(epoch_ms, 3)  : epoch -> TIMESTAMP_LTZ (an absolute instant); 3 = the input is in milliseconds
--   TO_TIMESTAMP(string, format)   : string -> TIMESTAMP (a local date-time without time zone)
-- A BIGINT cannot carry a watermark, but a computed timestamp column can (ts_epoch below)
CREATE TABLE txn (
  txn_id      STRING,
  epoch_ms    BIGINT,
  as400_date  STRING,
  as400_time  STRING,
  ts_epoch    AS TO_TIMESTAMP_LTZ(epoch_ms, 3),
  ts_as400    AS TO_TIMESTAMP(
                   CONCAT(CAST(1900 + CAST(SUBSTRING(as400_date, 1, 3) AS INT) AS STRING),
                          SUBSTRING(as400_date, 4, 4),
                          LPAD(as400_time, 6, '0')),
                   'yyyyMMddHHmmss'),
  WATERMARK FOR ts_epoch AS ts_epoch - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka', 'topic' = 'me02.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'me02',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE txn_times (
  txn_id         STRING,
  epoch_ms       BIGINT,
  ts_epoch       TIMESTAMP_LTZ(3),
  ts_as400       TIMESTAMP(3),
  sg_time        STRING,
  utc_time       STRING,
  business_date  STRING,
  hour_of_day    BIGINT,
  day_of_week    BIGINT,
  same_moment    BOOLEAN,
  PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'me', 'collection' = 'me02_txn_times'
);

-- Derived fields:
--   DATE_FORMAT(ts, pattern)          : timestamp -> formatted string
--   CONVERT_TZ(string, from, to)      : shift a 'yyyy-MM-dd HH:mm:ss' string from one time zone to another
--   HOUR(ts), DAYOFWEEK(ts)           : parts of a timestamp (DAYOFWEEK: 1 = Sunday ... 7 = Saturday)
--   CAST(ts_epoch AS TIMESTAMP(3))    : TIMESTAMP_LTZ -> local TIMESTAMP in the session time zone, to compare the two sources
INSERT INTO txn_times
SELECT
  txn_id,
  epoch_ms,
  CAST(ts_epoch AS TIMESTAMP_LTZ(3)),
  ts_as400,
  DATE_FORMAT(ts_as400, 'yyyy-MM-dd HH:mm:ss')                                         AS sg_time,
  CONVERT_TZ(DATE_FORMAT(ts_as400, 'yyyy-MM-dd HH:mm:ss'), 'Asia/Singapore', 'UTC')     AS utc_time,
  DATE_FORMAT(ts_as400, 'yyyy-MM-dd')                                                  AS business_date,
  HOUR(ts_as400)                                                                       AS hour_of_day,
  DAYOFWEEK(ts_as400)                                                                  AS day_of_week,
  CAST(ts_epoch AS TIMESTAMP(3)) = ts_as400                                            AS same_moment
FROM txn;
