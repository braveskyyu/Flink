<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 04-10 Watermarks and late data

[⬆ Examples home](../../README.md) | [04. Aggregations](../README.md)

**Scenario**: hourly transaction count and amount per channel, as in [04-03](../03-tumbling-windows/README.md), but the events do not arrive in order. It shows when Flink emits a window result, what happens to an event that arrives too late, and how to keep such events instead of losing them.

```
                 ┌─► 1-hour TUMBLE windows per channel ─► agg.ag10_hourly_volume
ag10.txn ─► Flink┤
                 └─► events too late for their window  ─► agg.ag10_late_txn
```

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job: the watermark, the windows, and a second `INSERT` that catches late events |
| [data/txn-1.txt](data/txn-1.txt) | Batch 1: five transactions between 10:05 and 11:02, one of them (10:58) out of order |
| [data/txn-2.txt](data/txn-2.txt) | Batch 2: one transaction at 11:20 |
| [data/txn-3.txt](data/txn-3.txt) | Batch 3: a transaction from 10:45 that arrives far too late, then 11:30 and 12:10 |

## What a watermark is

A window for 10:00–11:00 cannot be emitted when the first event after 11:00 arrives: events from 10:59 may still be on their way (network delays, a slow upstream system, a partition that is read a bit later). Flink needs to know **how long to wait**.

The **watermark** is Flink's statement "all events up to this time have arrived". It is defined on the source table:

```sql
event_time  TIMESTAMP(3),
WATERMARK FOR event_time AS event_time - INTERVAL '5' MINUTE
```

- The watermark is **the largest `event_time` seen so far, minus 5 minutes**. It only moves forward.
- An event may therefore arrive **up to 5 minutes out of order** and still be counted.
- A window is emitted **when the watermark passes its end**: the 10:00–11:00 window when an event from 11:05 or later has been seen.
- An event whose window **has already been emitted** is **late**: the window drops it, without an error and without a log message.

The watermark is driven by the **data**, not by the clock. If no new events arrive, the watermark does not move and open windows stay open.

## Key SQL (full version in [job.sql](job.sql))

**(1) Idle partitions**

```sql
SET 'table.exec.source.idle-timeout' = '10 s';
```

**(2) Hourly windows**

```sql
INSERT INTO hourly_volume
SELECT channel, window_start, window_end, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM TABLE(TUMBLE(TABLE txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
GROUP BY channel, window_start, window_end;
```

**(3) Catching late events**

```sql
INSERT INTO late_txn
SELECT txn_id, channel, amount, event_time, CURRENT_WATERMARK(event_time) AS watermark_at_arrival
FROM txn
WHERE CURRENT_WATERMARK(event_time) >= FLOOR(event_time TO HOUR) + INTERVAL '1' HOUR;
```

- `CURRENT_WATERMARK(event_time)` is the watermark at the moment the event is processed.
- `FLOOR(event_time TO HOUR) + INTERVAL '1' HOUR` is the end of the event's hourly window.
- If the watermark has already reached it, the window was emitted before this event arrived, so query (2) drops it. Query (3) writes it to `ag10_late_txn` instead, so it is not lost silently.

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

**1. Create the input topic with 2 partitions**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ag10.txn --partitions 2
```

All the data is sent to partition 0 (`-p 0` below), so partition 1 stays empty. This is on purpose: it shows why `table.exec.source.idle-timeout` is needed.

**2. Send batch 1**

```powershell
docker exec kcat kcat -b broker:9092 -t ag10.txn -p 0 -P -l "/examples/04. Aggregations/10-watermark-late-data/data/txn-1.txt"
```

| txn_id | channel | amount | event_time | |
|---|---|---|---|---|
| W01 | ATM | 100.00 | 10:05 | |
| W02 | ONLINE | 200.00 | 10:20 | |
| W03 | ATM | 300.00 | 10:50 | |
| W04 | ATM | 50.00 | 11:02 | watermark → 10:57 |
| W05 | ONLINE | 150.00 | 10:58 | arrives after W04 (out of order), but its 10:00–11:00 window is still open: counted |

**3. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Aggregations/10-watermark-late-data/job.sql"
```

**4. Check the result**

```powershell
'const d=db.getSiblingDB("agg"); print("--- ag10_hourly_volume ---"); d.ag10_hourly_volume.find().sort({window_start:1, channel:1}).forEach(x => print(x.window_start.toISOString().substr(11,5)+"-"+x.window_end.toISOString().substr(11,5)+"  "+x.channel+"  count="+x.txn_count+"  total="+x.total_amount)); print("--- ag10_late_txn ---"); d.ag10_late_txn.find().sort({_id:1}).forEach(x => print(x._id+"  "+x.channel+"  "+x.amount+"  event_time="+x.event_time.toISOString().substr(11,5)+"  watermark_at_arrival="+x.watermark_at_arrival.toISOString().substr(11,5)))' | docker exec -i mongo mongosh --quiet
```

```
--- ag10_hourly_volume ---
--- ag10_late_txn ---
```

Nothing yet. The latest event is 11:02, so the watermark is 10:57: the 10:00–11:00 window is not finished.

To see the watermark: Flink UI (<http://localhost:8081>) → `ag10-watermark-late-data` → click the box that contains `GlobalWindowAggregate` → **Watermarks** tab.

**5. Send batch 2**, then run the query from step 4 again

```powershell
docker exec kcat kcat -b broker:9092 -t ag10.txn -p 0 -P -l "/examples/04. Aggregations/10-watermark-late-data/data/txn-2.txt"
```

W06 (ONLINE, 80.00, 11:20) moves the watermark to 11:15, past the end of the 10:00–11:00 window:

```
--- ag10_hourly_volume ---
10:00-11:00  ATM  count=2  total=400.00
10:00-11:00  ONLINE  count=2  total=350.00
--- ag10_late_txn ---
```

W05 (10:58) arrived after W04 (11:02) but is counted: when it arrived, the watermark was only 10:57, so the 10:00–11:00 window was still open (it closes when the watermark reaches 11:00). The watermark does not filter events; it only decides when a window closes.

**6. Send batch 3**, then run the query from step 4 again

```powershell
docker exec kcat kcat -b broker:9092 -t ag10.txn -p 0 -P -l "/examples/04. Aggregations/10-watermark-late-data/data/txn-3.txt"
```

| txn_id | channel | amount | event_time | |
|---|---|---|---|---|
| W07 | ATM | 500.00 | 10:45 | the watermark is already 11:15: **late** |
| W08 | ONLINE | 40.00 | 11:30 | |
| W09 | ATM | 70.00 | 12:10 | watermark → 12:05: the 11:00–12:00 window is emitted |

```
--- ag10_hourly_volume ---
10:00-11:00  ATM  count=2  total=400.00              ← W07 (500.00) is not in here
10:00-11:00  ONLINE  count=2  total=350.00
11:00-12:00  ATM  count=1  total=50.00
11:00-12:00  ONLINE  count=2  total=120.00
--- ag10_late_txn ---
W07  ATM  500.00  event_time=10:45  watermark_at_arrival=11:15
```

The 10:00–11:00 ATM result stays at 400.00: a window result is final. Without query (3), W07 would be gone without a trace.

**7. Stop the job**: Flink UI → `ag10-watermark-late-data` → Cancel Job

## Pitfall: a partition without messages

Each Kafka partition has its own watermark, and the source passes on the **smallest** of them. A partition that never receives a message has no watermark at all, so it holds back the whole source.

This was tested with the same job **without** the `SET 'table.exec.source.idle-timeout'` line: after batches 1 and 2, **no window was ever emitted**, and the Watermarks tab of `GlobalWindowAggregate` showed *No Watermark*. The job was `RUNNING` and showed no error.

With `table.exec.source.idle-timeout = 10 s`, a partition that has received nothing for 10 seconds is marked **idle** and no longer counts. In production this is common:

- The topic has more partitions than there are active keys, or one partition is simply quiet (e.g. at night).
- The job's parallelism is higher than the number of partitions, so one source task has no partition at all.

The same can be set per table, with the Kafka table option `'scan.watermark.idle-timeout'` (also tested, same result).

## Choosing the watermark delay

| Delay | Effect |
|---|---|
| Shorter (e.g. 5 seconds) | Results are emitted sooner, but more events count as late and are dropped |
| Longer (e.g. 1 hour) | Fewer late events, but every window result waits that much longer, and more windows are kept in state |

First measure how far out of order the real data is: compare each event's `event_time` with the time it arrived in Kafka (the `timestamp` metadata column). The delay should cover almost all of them; catch the rest as in query (3).

If late events must change the result, a window is the wrong tool: a plain `GROUP BY channel, FLOOR(event_time TO HOUR)` ([04-01](../01-count-by-key/README.md) style) updates the result for every event, however late, but keeps state for every hour forever, so it needs a [state TTL](../09-state-ttl/README.md).

## Summary

- The watermark is Flink's "all events up to this time have arrived". It is driven by the data, not by the clock.
- A window is emitted once, when the watermark passes its end. Events for an emitted window are **dropped without an error**: catch them with `CURRENT_WATERMARK`.
- An empty or quiet Kafka partition stops the watermark. Set `table.exec.source.idle-timeout`.
- A job that is `RUNNING` but emits no window results: look at the **Watermarks** tab first.
