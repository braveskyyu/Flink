-- =====================================================================
-- 04-07 Top-N: a continuously updated ranking
--   Scenario: the top 3 merchants by total card spend.
--   Input  (Kafka topic)       : ag07.card_txn            (card transactions)
--   Output (MongoDB collection): agg.ag07_top_merchants   (3 documents, one per rank)
-- =====================================================================

SET 'pipeline.name' = 'ag07-top-n';

CREATE TABLE card_txn (
  txn_id    STRING,
  merchant  STRING,
  amount    DECIMAL(17, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'ag07.card_txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ag07',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

-- Primary key = the rank: the document for rank 1 always holds the current number 1, and so on
CREATE TABLE top_merchants (
  merchant_rank  BIGINT,
  merchant       STRING,
  total_spend    DECIMAL(38, 2),
  PRIMARY KEY (merchant_rank) NOT ENFORCED
) WITH (
  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017',
  'database' = 'agg', 'collection' = 'ag07_top_merchants'
);

-- Two layers:
--   inner : total spend per merchant (an updating GROUP BY, as in 04-01)
--   outer : ROW_NUMBER() OVER (ORDER BY total_spend DESC) ranks the merchants; WHERE rn <= 3 keeps the top 3.
-- DESC gives the top N; ASC would give the bottom N. The rank filter must be in the outer query.
-- Whenever a total changes, the ranking is recalculated and the changed ranks are updated in the sink.
INSERT INTO top_merchants
SELECT rn AS merchant_rank, merchant, total_spend
FROM (
  SELECT merchant, total_spend,
         ROW_NUMBER() OVER (ORDER BY total_spend DESC) AS rn
  FROM (
    SELECT merchant, SUM(amount) AS total_spend
    FROM card_txn
    GROUP BY merchant
  )
)
WHERE rn <= 3;
