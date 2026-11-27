<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-07 Top-N

[⬆ Examples home](../../README.md) | [05. Aggregations](../README.md)

**Scenario**: the top 3 merchants by total card spend, kept up to date as transactions arrive.

```
ag07.card_txn ─► total per merchant ─► rank ─► agg.ag07_top_merchants (MongoDB, 3 documents: rank 1, 2, 3)
```

Reference: [Top (or bottom) N events](https://developer.confluent.io/confluent-tutorials/top-N/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/card-txn.txt](data/card-txn.txt) | Test messages, sent to Kafka topic `ag07.card_txn` |
| [data/card-txn-more.txt](data/card-txn-more.txt) | Second batch of test messages, sent to Kafka topic `ag07.card_txn` |

## Key SQL (full version in [job.sql](job.sql))

```sql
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
```

Three layers, from the inside out:

1. **Total per merchant**: an updating `GROUP BY`, as in [05-01](../01-count-by-key/README.md).
2. **`ROW_NUMBER() OVER (ORDER BY total_spend DESC)`**: rank merchants by total. `DESC` gives the top N; `ASC` the bottom N. Add `PARTITION BY` for a ranking per group, e.g. per merchant category.
3. **`WHERE rn <= 3`**: keep the top 3. The filter must be in the outer query; it is what makes Flink run this as an efficient Top-N.

The sink key is the rank (`merchant_rank`): the document for rank 1 always holds the current number one. When a total changes, Flink recalculates the ranking and updates the ranks that changed.

## Run (PowerShell, from the examples folder)

**1. Send batch 1**

```powershell
docker exec kcat kcat -b broker:9092 -t ag07.card_txn -P -l "/examples/05. Aggregations/07-top-n/data/card-txn.txt"
```

Totals: APPLE 999, NTUC 200, GRAB 100, SHOPEE 85, STARBUCKS 12.

**2. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/07-top-n/job.sql"
```

**3. Check the result**

```powershell
'db.getSiblingDB("agg").ag07_top_merchants.find().sort({_id:1}).forEach(x => print("#"+x.merchant_rank+"  "+x.merchant+"  "+x.total_spend))' | docker exec -i mongo mongosh --quiet
```

```
#1  APPLE  999.00
#2  NTUC  200.00
#3  GRAB  100.00
```

**4. Send batch 2** (SHOPEE +300 → 385) and run the query from step 3 again

```powershell
docker exec kcat kcat -b broker:9092 -t ag07.card_txn -P -l "/examples/05. Aggregations/07-top-n/data/card-txn-more.txt"
```

```
#1  APPLE  999.00
#2  SHOPEE  385.00
#3  NTUC  200.00
```

SHOPEE jumped to rank 2, NTUC moved down to 3, and GRAB dropped out of the top 3.

**5. Stop the job**: Flink UI → `ag07-top-n` → Cancel Job

## Try it yourself

- Show the bottom 2 merchants: `ORDER BY total_spend ASC` and `rn <= 2`.
- Rank by number of transactions instead of total spend.
