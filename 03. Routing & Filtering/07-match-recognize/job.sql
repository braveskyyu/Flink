-- =====================================================================
-- 03-07 MATCH_RECOGNIZE: find a pattern in an event stream
--   Scenario: card testing fraud - a tiny amount is charged first to check that the card works,
--             immediately followed by a large purchase within 10 minutes.
--   Input  (Kafka topic)       : rf07.card-txn               (card transactions)
--   Output (MongoDB collection): rf.rf07_card_testing_alert  (one alert per pattern match)
-- =====================================================================

SET 'pipeline.name' = 'rf07-match-recognize';

CREATE TABLE card_txn (
  txn_id      STRING,
  card_no     STRING,
  amount      DECIMAL(17, 2),
  merchant    STRING,
  event_time  TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka', 'topic' = 'rf07.card-txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'rf07',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

CREATE TABLE card_testing_alert (
  card_no       STRING,
  small_txn_id  STRING,
  small_amount  DECIMAL(17, 2),
  small_time    TIMESTAMP(3),
  large_txn_id  STRING,
  large_amount  DECIMAL(17, 2),
  large_time    TIMESTAMP(3),
  PRIMARY KEY (card_no, large_txn_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'rf', 'collection' = 'rf07_card_testing_alert'
);

-- What each part of MATCH_RECOGNIZE means (in the order written):
--   PARTITION BY card_no            look for the pattern separately for each card
--   ORDER BY event_time             sort by event time before matching (must be a time attribute, ascending)
--   MEASURES ...                    values to output for a match; S.xxx refers to the row matched as S
--   ONE ROW PER MATCH               one output row per match (the only mode Flink supports)
--   AFTER MATCH SKIP PAST LAST ROW  after a match, continue searching after the last row of that match
--   PATTERN (S L)                   the pattern: one S row immediately followed by one L row (nothing in between)
--   WITHIN INTERVAL '10' MINUTE     the whole pattern must complete within 10 minutes
--   DEFINE                          what an S row and an L row look like
INSERT INTO card_testing_alert
SELECT *
FROM card_txn
MATCH_RECOGNIZE (
  PARTITION BY card_no
  ORDER BY event_time
  MEASURES
    S.txn_id     AS small_txn_id,
    S.amount     AS small_amount,
    S.event_time AS small_time,
    L.txn_id     AS large_txn_id,
    L.amount     AS large_amount,
    L.event_time AS large_time
  ONE ROW PER MATCH
  AFTER MATCH SKIP PAST LAST ROW
  PATTERN (S L) WITHIN INTERVAL '10' MINUTE
  DEFINE
    S AS S.amount < 5,
    L AS L.amount > 1000
);
