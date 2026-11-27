<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-08 Top-N per time window

[⬆ Examples home](../../README.md) | [05. Aggregations](../README.md)

**Scenario**: the top 2 merchants by card spend in each hour.

```
ag08.card_txn ─► spend per merchant per hour ─► rank within each hour ─► agg.ag08_hourly_top_merchants (MongoDB, 2 documents per hour)
```

Reference: [Top (or bottom) N events per-time window](https://developer.confluent.io/confluent-tutorials/windowed-top-N/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/card-txn.txt](data/card-txn.txt) | Test messages, sent to Kafka topic `ag08.card_txn` |

## Key SQL (full version in [job.sql](job.sql))

```sql
SELECT window_start, window_end, rn AS merchant_rank, merchant, total_spend
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY total_spend DESC) AS rn
  FROM (
    SELECT window_start, window_end, merchant, SUM(amount) AS total_spend
    FROM TABLE(TUMBLE(TABLE card_txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
    GROUP BY window_start, window_end, merchant
  )
)
WHERE rn <= 2;
```

It combines [05-03](../03-tumbling-windows/README.md) (spend per merchant per hour) with [05-07](../07-top-n/README.md) (ranking). The difference from 05-07 is **`PARTITION BY window_start, window_end`**: each hour gets its own ranking.

| | 05-07 Top-N | 05-08 Top-N per window |
|---|---|---|
| Ranking over | All data so far | Each window separately |
| Results | Updated whenever totals change | Emitted once per window, when it closes; final |
| State | Grows with the number of merchants | Dropped after each window |

## Run (PowerShell, from the examples folder)

**1. Create the input topic with 1 partition**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ag08.card_txn --partitions 1
```

**2. Send the sample data** (the 12:10 transaction moves the watermark past 12:00)

```powershell
docker exec kcat kcat -b broker:9092 -t ag08.card_txn -P -l "/examples/05. Aggregations/08-top-n-per-window/data/card-txn.txt"
```

**3. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/08-top-n-per-window/job.sql"
```

**4. Check the result**

```powershell
'db.getSiblingDB("agg").ag08_hourly_top_merchants.find().sort({window_start:1, merchant_rank:1}).forEach(x => print(x.window_start.toISOString().substr(11,5)+"-"+x.window_end.toISOString().substr(11,5)+"  #"+x.merchant_rank+"  "+x.merchant+"  "+x.total_spend))' | docker exec -i mongo mongosh --quiet
```

**5. Stop the job**: Flink UI → `ag08-top-n-per-window` → Cancel Job

## Result

Input per hour: 10:00–11:00 NTUC 230, GRAB 100, APPLE 50; 11:00–12:00 APPLE 999, SHOPEE 300, GRAB 20.

```
10:00-11:00  #1  NTUC  230.00
10:00-11:00  #2  GRAB  100.00
11:00-12:00  #1  APPLE  999.00
11:00-12:00  #2  SHOPEE  300.00
```

APPLE is third in the first hour but first in the second: each hour is ranked on its own. The 12:00–13:00 hour is still open.

## Try it yourself

- Show only the single top merchant per hour (`rn = 1`).
- Use 30-minute windows and compare.
