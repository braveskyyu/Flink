<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-03 Tumbling windows

[⬆ Examples home](../../README.md) | [05. Aggregations](../README.md)

**Scenario**: hourly transaction count and amount per channel.

```
ag03.txn ─► 1-hour TUMBLE windows per channel ─► agg.ag03_hourly_volume (MongoDB, one document per channel per hour)
```

Reference: [Tumbling windows](https://developer.confluent.io/confluent-tutorials/tumbling-windows/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/txn.txt](data/txn.txt) | Test messages, sent to Kafka topic `ag03.txn` |

## Tumbling windows

Fixed-length windows that do **not overlap**; every event belongs to exactly one window:

```
|---- 10:00 ~ 11:00 ----|---- 11:00 ~ 12:00 ----|---- 12:00 ~ 13:00 ----|
 10:05 10:20 10:40 10:55  11:10 11:30 11:45        12:10
```

## Key SQL (full version in [job.sql](job.sql))

```sql
SELECT channel, window_start, window_end, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM TABLE(TUMBLE(TABLE txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
GROUP BY channel, window_start, window_end;
```

- **`TABLE(TUMBLE(TABLE txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR))`** is a window table-valued function. It returns the rows of `txn` with two extra columns, `window_start` and `window_end`.
- **`GROUP BY ..., window_start, window_end`** aggregates per window.
- A window is emitted **once**, when the watermark passes `window_end`; after that its state is dropped and late events for it are ignored.

## Run (PowerShell, from the examples folder)

**1. Create the input topic with 1 partition**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ag03.txn --partitions 1
```

**2. Send the sample data** (the last event, 12:10, moves the watermark past 12:00)

```powershell
docker exec kcat kcat -b broker:9092 -t ag03.txn -P -l "/examples/05. Aggregations/03-tumbling-windows/data/txn.txt"
```

**3. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/03-tumbling-windows/job.sql"
```

**4. Check the result**

```powershell
'db.getSiblingDB("agg").ag03_hourly_volume.find().sort({window_start:1, channel:1}).forEach(x => print(x.window_start.toISOString().substr(11,5)+"-"+x.window_end.toISOString().substr(11,5)+"  "+x.channel+"  count="+x.txn_count+"  total="+x.total_amount))' | docker exec -i mongo mongosh --quiet
```

**5. Stop the job**: Flink UI → `ag03-tumbling-windows` → Cancel Job

## Result

```
10:00-11:00  ATM  count=2  total=400.00
10:00-11:00  ONLINE  count=2  total=300.00
11:00-12:00  ATM  count=1  total=200.00
11:00-12:00  ONLINE  count=2  total=500.00
```

The 12:00–13:00 window (the 12:10 ATM transaction) is not in the output: it is still open.

## Try it yourself

- Make the 12:00 window close: in Kafka UI send `{"txn_id":"T09","channel":"ATM","amount":1.00,"event_time":"2026-11-26 13:05:00"}` to `ag03.txn`.
- Change the size to `INTERVAL '30' MINUTE` and predict the result before running it.
