<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 04-09 State TTL

[⬆ Examples home](../../README.md) | [04. Aggregations](../README.md)

**Scenario**: the same running transaction count per account as in [04-01](../01-count-by-key/README.md), computed twice: once without a state TTL and once with a TTL of 30 seconds. The comparison shows what a TTL saves, and what it costs.

```
                 ┌─► GROUP BY acct_no (no TTL)  ─► agg.ag09_txn_count
ag09.txn ─► Flink┤
                 └─► GROUP BY acct_no (TTL 30 s) ─► agg.ag09_txn_count_ttl
```

## Why a state TTL?

A `GROUP BY`, a regular join, a deduplication or a Top-N on a stream keeps state **for every key it has ever seen, forever**. With account numbers that is fine, but with keys that keep coming and never return (transaction IDs, session IDs, one-off references) the state grows without limit, until the job runs out of memory or checkpoints become very slow.

A **state TTL** (time to live) tells Flink: drop the state of a key that has not been updated for this long.

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job: two `INSERT`s, one with the `STATE_TTL` hint |
| [data/txn-1.txt](data/txn-1.txt) | Batch 1: A1001 twice, A1002 once |
| [data/txn-2.txt](data/txn-2.txt) | Batch 2, sent **after more than 30 s**: A1001 again, A1003 for the first time |
| [data/txn-3.txt](data/txn-3.txt) | Batch 3, sent **right after** batch 2: A1003 again |

## Key SQL (full version in [job.sql](job.sql))

```sql
-- No TTL
INSERT INTO txn_count
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;

-- TTL 30 s, for this query only
INSERT INTO txn_count_ttl
SELECT /*+ STATE_TTL('txn' = '30s') */ acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;
```

There are two ways to set a TTL:

| | How | Applies to |
|---|---|---|
| Job setting | `SET 'table.exec.state.ttl' = '1 d';` | Every stateful operator of the job (default: `0`, no TTL) |
| `STATE_TTL` hint | `SELECT /*+ STATE_TTL('<table or alias>' = '<ttl>') */ ...` | One aggregation or join; overrides the job setting |

This job uses the hint so that both results can be compared in one job. In a real job the job setting is the usual choice.

How the TTL works:

- It is counted from the **last update** of a key: every new transaction for an account starts its 30 s again.
- It uses **processing time** (the clock of the Flink cluster), not the event time in the data.
- When it expires, Flink only **forgets** the state. It does not send anything to the sink, so the document in MongoDB stays as it was.

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

**1. Send batch 1**

```powershell
docker exec kcat kcat -b broker:9092 -t ag09.txn -P -l "/examples/04. Aggregations/09-state-ttl/data/txn-1.txt"
```

**2. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Aggregations/09-state-ttl/job.sql"
```

**3. Check the result**

```powershell
'const d=db.getSiblingDB("agg"); ["ag09_txn_count","ag09_txn_count_ttl"].forEach(n=>{print("--- "+n+" ---"); d[n].find().sort({_id:1}).forEach(x=>print(x._id+"  count="+x.txn_count+"  total="+x.total_amount))})' | docker exec -i mongo mongosh --quiet
```

Both collections are the same:

```
--- ag09_txn_count ---
A1001  count=2  total=140.00
A1002  count=1  total=250.00
--- ag09_txn_count_ttl ---
A1001  count=2  total=140.00
A1002  count=1  total=250.00
```

**4. Wait at least 30 seconds**, then send batch 2

```powershell
docker exec kcat kcat -b broker:9092 -t ag09.txn -P -l "/examples/04. Aggregations/09-state-ttl/data/txn-2.txt"
```

Run the query from step 3 again:

```
--- ag09_txn_count ---
A1001  count=3  total=200.00
A1002  count=1  total=250.00
A1003  count=1  total=75.00
--- ag09_txn_count_ttl ---
A1001  count=1  total=60.00      ← A1001's state had expired: counting started again from zero
A1002  count=1  total=250.00     ← state expired too, but the document is unchanged
A1003  count=1  total=75.00
```

**5. Send batch 3 right away** (within 30 s of batch 2)

```powershell
docker exec kcat kcat -b broker:9092 -t ag09.txn -P -l "/examples/04. Aggregations/09-state-ttl/data/txn-3.txt"
```

Run the query from step 3 again:

```
--- ag09_txn_count ---
A1001  count=3  total=200.00
A1002  count=1  total=250.00
A1003  count=2  total=100.00
--- ag09_txn_count_ttl ---
A1001  count=1  total=60.00
A1002  count=1  total=250.00
A1003  count=2  total=100.00     ← updated within 30 s: state kept, same result as without TTL
```

**6. Stop the job**: Flink UI → `ag09-state-ttl` → Cancel Job

## Summary

- A state TTL keeps state from growing forever, but **an expired key starts again from zero**, and nothing reports that it happened. Set it **longer than the longest gap** between two updates of the same key.
- Good uses: deduplication by transaction ID (a duplicate arrives within minutes, not months), joins and aggregations over keys that stop being used.
- Window aggregations ([04-03](../03-tumbling-windows/README.md) to [04-05](../05-cumulating-windows/README.md), [04-08](../08-top-n-per-window/README.md)) do not need a TTL: their state is dropped when the window closes.
