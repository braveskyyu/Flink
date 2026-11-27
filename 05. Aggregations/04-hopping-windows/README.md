<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-04 Hopping windows

[⬆ Examples home](../../README.md) | [05. Aggregations](../README.md)

**Scenario**: each card's spend over the last 1 hour, recalculated every 30 minutes.

```
ag04.card_txn ─► 1-hour HOP windows every 30 minutes, per card ─► agg.ag04_rolling_spend (MongoDB, one document per card per window)
```

Reference: [Hopping windows](https://developer.confluent.io/confluent-tutorials/hopping-windows/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/card-txn.txt](data/card-txn.txt) | Test messages, sent to Kafka topic `ag04.card_txn` |

## Hopping windows

Fixed-size windows that start every *slide* and **overlap** when the slide is smaller than the size. With size 1 hour and slide 30 minutes, every event falls into 2 windows:

```
09:30 ──────── 10:30
      10:00 ──────── 11:00
            10:30 ──────── 11:30
                  11:00 ──────── 12:00
   ▲ 10:10 is in 09:30-10:30 and 10:00-11:00
```

## Key SQL (full version in [job.sql](job.sql))

```sql
SELECT card_no, window_start, window_end, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM TABLE(HOP(TABLE card_txn, DESCRIPTOR(event_time), INTERVAL '30' MINUTE, INTERVAL '1' HOUR))
GROUP BY card_no, window_start, window_end;
```

- `HOP(TABLE t, DESCRIPTOR(time), slide, size)`: note that the **slide comes before the size**.
- If slide = size, the windows stop overlapping and HOP becomes TUMBLE.
- Windows without any event for a card produce no row for that card.

## Run (PowerShell, from the examples folder)

**1. Create the input topic with 1 partition**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ag04.card_txn --partitions 1
```

**2. Send the sample data** (CARD-9 at 12:40 only moves the watermark)

```powershell
docker exec kcat kcat -b broker:9092 -t ag04.card_txn -P -l "/examples/05. Aggregations/04-hopping-windows/data/card-txn.txt"
```

**3. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/04-hopping-windows/job.sql"
```

**4. Check the result**

```powershell
'db.getSiblingDB("agg").ag04_rolling_spend.find().sort({card_no:1, window_start:1}).forEach(x => print(x.card_no+"  "+x.window_start.toISOString().substr(11,5)+"-"+x.window_end.toISOString().substr(11,5)+"  count="+x.txn_count+"  total="+x.total_amount))' | docker exec -i mongo mongosh --quiet
```

**5. Stop the job**: Flink UI → `ag04-hopping-windows` → Cancel Job

## Result

Input: CARD-1 spent 100 at 10:10, 200 at 10:40 and 50 at 11:10; CARD-2 spent 500 at 10:20.

```
CARD-1  09:30-10:30  count=1  total=100.00
CARD-1  10:00-11:00  count=2  total=300.00
CARD-1  10:30-11:30  count=2  total=250.00
CARD-1  11:00-12:00  count=1  total=50.00
CARD-2  09:30-10:30  count=1  total=500.00
CARD-2  10:00-11:00  count=1  total=500.00
```

Each transaction is counted in two consecutive windows, which gives a "last hour" figure every 30 minutes.

## Try it yourself

- Change the slide to `INTERVAL '15' MINUTE`. How many windows does each event belong to now?
- Change the slide to `INTERVAL '1' HOUR` and compare with [05-03](../03-tumbling-windows/README.md).
