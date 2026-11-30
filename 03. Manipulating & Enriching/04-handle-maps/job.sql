-- =====================================================================
-- 03-04 Handle maps: read and use key/value attributes
--   Scenario: card transactions carry a free-form "attrs" object whose keys differ between channels.
--   Input  (Kafka topic)       : me04.txn               (transactions with an attrs map)
--   Output (MongoDB collection): me.me04_txn_flat       (selected attributes as regular columns)
-- =====================================================================

SET 'pipeline.name' = 'me04-handle-maps';

-- A JSON object with arbitrary keys is read as MAP<STRING, STRING>
CREATE TABLE txn (
  txn_id   STRING,
  amount   DECIMAL(17, 2),
  attrs    MAP<STRING, STRING>
) WITH (
  'connector' = 'kafka', 'topic' = 'me04.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'me04',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE txn_flat (
  txn_id       STRING,
  amount       DECIMAL(17, 2),
  channel      STRING,
  terminal_id  STRING,
  city         STRING,
  attr_count   INT,
  attr_keys    ARRAY<STRING>,
  source_info  MAP<STRING, STRING>,
  PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'me', 'collection' = 'me04_txn_flat'
);

-- attrs['key']                : value for a key; NULL if the key is missing
-- COALESCE(attrs['city'], ...) : default for a missing key
-- CARDINALITY(attrs)          : number of entries
-- MAP_KEYS(attrs)             : the keys as an array
-- MAP['k1', v1, 'k2', v2]     : build a new map
INSERT INTO txn_flat
SELECT
  txn_id,
  amount,
  attrs['channel']                                   AS channel,
  attrs['terminal_id']                               AS terminal_id,
  COALESCE(attrs['city'], 'UNKNOWN')                 AS city,
  CARDINALITY(attrs)                                 AS attr_count,
  MAP_KEYS(attrs)                                    AS attr_keys,
  MAP['system', 'CARDS', 'channel', attrs['channel']] AS source_info
FROM txn;
