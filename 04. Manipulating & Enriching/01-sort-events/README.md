<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 04-01 Sort events

[⬆ Examples home](../../README.md) | [04. Manipulating & Enriching](../README.md)

**Scenario**: transactions reach Kafka out of order (network delays, retries, several upstream systems). A downstream consumer needs them in the order they actually happened.

```
me01.txn (arrival order: T1 T3 T2 T5 T4 T6 T0) ─► ORDER BY event_time ─► me01.txn-sorted (T1 T2 T3 T4 T5)
```

The output is a **Kafka topic**, not MongoDB: order is a property of a stream; documents in a collection have no order.

Reference: [Sort events](https://developer.confluent.io/confluent-tutorials/sorting/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/txn.txt](data/txn.txt) | Test messages, sent to Kafka topic `me01.txn` |

## Key SQL (full version in [job.sql](job.sql))

```sql
WATERMARK FOR event_time AS event_time - INTERVAL '10' MINUTE
...
'scan.watermark.emit.strategy' = 'on-event'
...
INSERT INTO txn_sorted
SELECT txn_id, acct_no, amount, event_time
FROM txn
ORDER BY event_time;
```

How sorting a stream works:

- A stream never ends, so Flink cannot "sort everything". It can only sort what it knows is complete, and the **watermark** says how far that is.
- The watermark here is "latest event time seen − 10 minutes". Events are held in state until the watermark passes them, then released **in event-time order**.
- An event that arrives when the watermark is already past its time is **too late** and is dropped.
- In a streaming query, `ORDER BY` must start with a **time attribute, ascending**. Sorting by amount, for example, is not allowed.
- `'scan.watermark.emit.strategy' = 'on-event'` updates the watermark after every event. The default updates it periodically (every 200 ms), so with a handful of messages read in one go the outcome could depend on timing.

## Run (PowerShell, from the examples folder)

**1. Create the input topic with 1 partition**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic me01.txn --partitions 1
```

**2. Send the sample data**

```powershell
docker exec kcat kcat -b broker:9092 -t me01.txn -P -l "/examples/04. Manipulating & Enriching/01-sort-events/data/txn.txt"
```

What happens, message by message (in arrival order). Two rules:

- watermark = the latest event time seen so far − 10 minutes; it only moves forward.
- An event is output once the watermark is at or past its event time. Each time the watermark moves, every buffered event with time ≤ watermark is output, in event-time order.

| Arrives | Txn | Event time | Latest seen | Watermark | Buffered (sorted) | Output |
|---|---|---|---|---|---|---|
| 1 | T1 | 10:00 | 10:00 | 09:50 | T1 | — |
| 2 | T3 | 10:06 | 10:06 | 09:56 | T1, T3 | — |
| 3 | T2 | 10:03 | 10:06 | 09:56 (unchanged: T2 is older than 10:06) | T1, T2, T3 | — |
| 4 | T5 | 10:12 | 10:12 | **10:02** | T2, T3, T5 | **T1** (10:00 ≤ 10:02) |
| 5 | T4 | 10:09 | 10:12 | 10:02 (unchanged) | T2, T3, T4, T5 | — |
| 6 | T6 | 10:30 | 10:30 | **10:20** | T6 | **T2, T3, T4, T5** |
| 7 | T0 | 09:30 | 10:30 | 10:20 | T6 | — (09:30 < 10:20: too late, dropped) |

T6 stays buffered until the watermark reaches 10:30, i.e. until an event at 10:40 or later arrives.

**3. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Manipulating & Enriching/01-sort-events/job.sql"
```

**4. Check the result** (read the output topic from the beginning)

```powershell
docker exec kcat kcat -b broker:9092 -t me01.txn-sorted -C -e -q
```

**5. Stop the job**: Flink UI → `me01-sort-events` → Cancel Job

## Result

```
{"txn_id":"T1","acct_no":"A1001","amount":100,"event_time":"2026-11-26 10:00:00"}
{"txn_id":"T2","acct_no":"A1001","amount":200,"event_time":"2026-11-26 10:03:00"}
{"txn_id":"T3","acct_no":"A1002","amount":300,"event_time":"2026-11-26 10:06:00"}
{"txn_id":"T4","acct_no":"A1002","amount":400,"event_time":"2026-11-26 10:09:00"}
{"txn_id":"T5","acct_no":"A1003","amount":500,"event_time":"2026-11-26 10:12:00"}
```

T1–T5 come out in event-time order. T6 has not been released yet (the watermark is at 10:20), and T0 was dropped as late.

## Try it yourself

- In Kafka UI, send `{"txn_id":"T7","acct_no":"A1001","amount":700,"event_time":"2026-11-26 11:00:00"}` to `me01.txn`. The watermark moves to 10:50 and T6 is released.
- Change the watermark to `- INTERVAL '61' MINUTE` and run again (clear the data first, see the [04 overview](../README.md#running-a-case-again-clean-slate)). Now **nothing** is output after the 7 sample messages: the watermark only reaches 09:29 (10:30 − 61 minutes), which is before every transaction. Then send `{"txn_id":"T8","acct_no":"A1001","amount":800,"event_time":"2026-11-26 11:40:00"}` to `me01.txn`: the watermark moves to 10:39 and T0–T6 are all output in order, T0 first, because T0 (09:30) was not late this time. A larger delay tolerates more lateness, but results wait longer.
