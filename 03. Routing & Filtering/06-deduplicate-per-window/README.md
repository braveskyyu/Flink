<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 03-06 Deduplicate per time window

[⬆ Examples home](../../README.md) | [03. Routing & Filtering](../README.md)

**Scenario**: whenever a balance check finds an account below its minimum, a "low balance" alert is produced. To avoid disturbing customers, **each account is notified at most once per hour**.

```
rf06.low-balance (Kafka) ─► deduplicate per 1-hour window + account ─► rf.rf06_low_balance_notify (MongoDB, primary key acct_no + window_start)
```

Reference: [Deduplicate events per-time window](https://developer.confluent.io/confluent-tutorials/deduplication-windowed/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/low-balance.txt](data/low-balance.txt) | Test messages, sent to Kafka topic `rf06.low-balance` |

## New concept: tumbling window (TUMBLE)

Time is cut into **fixed-length, non-overlapping** slices, and each row falls into one slice by its event time:

```
|---- 10:00 ~ 11:00 ----|---- 11:00 ~ 12:00 ----|---- 12:00 ~ 13:00 ----|
   10:05  10:20  10:50     11:10  11:15  11:40     12:30
```

## Key SQL (full version in [job.sql](job.sql))

```sql
SELECT acct_no, balance, event_time, window_start, window_end
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY window_start, window_end, acct_no ORDER BY event_time ASC) AS rn
  FROM TABLE(TUMBLE(TABLE low_balance, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
)
WHERE rn = 1;
```

Read it in two layers:

1. **Innermost, `TABLE(TUMBLE(...))`**: the window function. It assigns each row of `low_balance` to a 1-hour window by `event_time` and **adds two columns**, `window_start` and `window_end`.
2. **Deduplication around it** (the same pattern as case 5): the only difference is that `PARTITION BY` also includes `window_start, window_end`, so "same window and same account" is one group, and the first row of each group is kept.

## How this differs from regular deduplication (case 5)

| | Case 5: regular deduplication | This case: window deduplication |
|---|---|---|
| Scope | Forever (all time) | Each window separately |
| When results are emitted | **Immediately** when the first row arrives | **After the window closes** (the watermark passes window_end) |
| State | Kept forever (needs a TTL) | **Cleaned up automatically** when the window closes |

## Run (PowerShell)

**1. Create the input topic with 1 partition** (windows depend on the watermark; see the [top-level README](../README.md))

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic rf06.low-balance --partitions 1
```

**2. Send the sample data**

```powershell
docker exec kcat kcat -b broker:9092 -t rf06.low-balance -P -l "/examples/03. Routing & Filtering/06-deduplicate-per-window/data/low-balance.txt"
```

What the sample data covers:

| Window | A1001 | A1002 | A1003 |
|---|---|---|---|
| 10:00–11:00 | 10:05, 10:20, 10:50 (3 alerts) | 10:30 | — |
| 11:00–12:00 | 11:10, 11:40 (2 alerts) | 11:15 | — |
| 12:00–13:00 | — | — | 12:30 |

**3. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Routing & Filtering/06-deduplicate-per-window/job.sql"
```

**4. Check the result**

```powershell
'db.getSiblingDB("rf").rf06_low_balance_notify.find().sort({_id:1}).forEach(x => print(x.acct_no+"  window="+x.window_start.toISOString()+"  first_alert="+x.event_time.toISOString()+"  balance="+x.balance))' | docker exec -i mongo mongosh --quiet
```

**5. Stop the job**: Flink UI → `rf06-deduplicate-per-window` → Cancel Job

## Result

```
A1001  window=2026-11-26T10:00:00.000Z  first_alert=2026-11-26T10:05:00.000Z  balance=80.00
A1001  window=2026-11-26T11:00:00.000Z  first_alert=2026-11-26T11:10:00.000Z  balance=30.00
A1002  window=2026-11-26T10:00:00.000Z  first_alert=2026-11-26T10:30:00.000Z  balance=10.00
A1002  window=2026-11-26T11:00:00.000Z  first_alert=2026-11-26T11:15:00.000Z  balance=5.00
```

Each document's `_id` is `{ acct_no: 'A1001', window_start: ISODate('2026-11-26T10:00:00.000Z') }`, i.e. "account + window".

- 10:00 window: of A1001's 3 alerts only the first (10:05) is kept; A1002 has one.
- 11:00 window: of A1001's 2 alerts only the first (11:10) is kept; A1002 has one.
- **A1003 (12:30) is not in the output!** It belongs to the 12:00–13:00 window, which only closes when the watermark reaches 13:00. The watermark is at 12:29:55 (the last message, 12:30, minus 5 seconds). Until then, more A1003 alerts with times between 12:00 and 13:00 could still arrive, some possibly earlier than 12:30, so Flink cannot yet decide which alert is the first one in that hour.

## Try it yourself

- Make the 12:00 window emit: in Kafka UI, send a message to `rf06.low-balance` with a time after 13:00:05, for example
  `{"acct_no":"A9999","balance":1.00,"event_time":"2026-11-26 13:10:00"}`
  It pushes the watermark past 13:00, and the A1003 alert is emitted. This is "data moves time forward".
- Change `INTERVAL '1' HOUR` to `INTERVAL '30' MINUTE`, predict how many rows will be emitted, then run it to check.
