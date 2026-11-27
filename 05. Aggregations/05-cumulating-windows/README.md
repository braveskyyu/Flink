<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-05 Cumulating windows

[⬆ Examples home](../../README.md) | [05. Aggregations](../README.md)

**Scenario**: each card's spend so far today, reported every hour, and flagged once it exceeds a daily limit of 1,000.

```
ag05.card_txn ─► CUMULATE: step 1 hour, max 1 day ─► agg.ag05_daily_spend (MongoDB, one document per card per hourly step)
```

Reference: [Cumulating windows](https://developer.confluent.io/confluent-tutorials/cumulating-windows/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/card-txn.txt](data/card-txn.txt) | Test messages, sent to Kafka topic `ag05.card_txn` |

## Cumulating windows

All windows of a period share the **same start**; their end grows step by step up to a maximum size:

```
00:00 ──── 10:00         spent so far at 10:00
00:00 ─────── 11:00      spent so far at 11:00
00:00 ────────── 12:00   spent so far at 12:00
 ...   (up to 00:00 ── 24:00, then a new day starts)
```

A daily total from a 1-day tumbling window would only arrive at midnight. A cumulating window gives the running daily total every hour.

## Key SQL (full version in [job.sql](job.sql))

```sql
SELECT card_no, window_start, window_end,
       SUM(amount)        AS spent_so_far,
       SUM(amount) > 1000 AS over_limit
FROM TABLE(CUMULATE(TABLE card_txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR, INTERVAL '1' DAY))
GROUP BY card_no, window_start, window_end;
```

`CUMULATE(TABLE t, DESCRIPTOR(time), step, max size)`: each `[start, end)` window is emitted when the watermark passes its end.

## Run (PowerShell, from the examples folder)

**1. Create the input topic with 1 partition**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ag05.card_txn --partitions 1
```

**2. Send the sample data** (CARD-9 at 13:05 only moves the watermark)

```powershell
docker exec kcat kcat -b broker:9092 -t ag05.card_txn -P -l "/examples/05. Aggregations/05-cumulating-windows/data/card-txn.txt"
```

**3. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/05-cumulating-windows/job.sql"
```

**4. Check the result**

```powershell
'db.getSiblingDB("agg").ag05_daily_spend.find().sort({card_no:1, window_end:1}).forEach(x => print(x.card_no+"  "+x.window_start.toISOString().substr(11,5)+"-"+x.window_end.toISOString().substr(11,5)+"  spent_so_far="+x.spent_so_far+"  over_limit="+x.over_limit))' | docker exec -i mongo mongosh --quiet
```

**5. Stop the job**: Flink UI → `ag05-cumulating-windows` → Cancel Job

## Result

Input: CARD-1 spent 300 at 09:15, 500 at 10:20 and 400 at 11:05; CARD-2 spent 200 at 10:40.

```
CARD-1  00:00-10:00  spent_so_far=300.00  over_limit=false
CARD-1  00:00-11:00  spent_so_far=800.00  over_limit=false
CARD-1  00:00-12:00  spent_so_far=1200.00  over_limit=true
CARD-1  00:00-13:00  spent_so_far=1200.00  over_limit=true
CARD-2  00:00-11:00  spent_so_far=200.00  over_limit=false
CARD-2  00:00-12:00  spent_so_far=200.00  over_limit=false
CARD-2  00:00-13:00  spent_so_far=200.00  over_limit=false
```

- CARD-1 crossed the limit in the 11:00–12:00 hour; the 12:00 report flags it.
- Steps before a card's first transaction of the day produce no row for it (CARD-2 starts at 11:00).
- The 13:00–14:00 step is still open.

## Try it yourself

- Change the step to `INTERVAL '30' MINUTE` and compare.
- Add a transaction on the next day and see the total restart from zero.
