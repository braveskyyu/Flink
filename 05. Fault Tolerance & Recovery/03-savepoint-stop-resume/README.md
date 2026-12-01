<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-03 Stop with a savepoint and resume

[⬆ Examples home](../../README.md) | [05. Fault Tolerance & Recovery](../README.md)

**Scenario**: a running job has to be stopped on purpose, for example to upgrade Flink or to move it to another cluster. New transactions keep arriving while it is stopped. When it starts again, the totals per account must continue from where they were.

```
ft03.txn ─► GROUP BY acct_no (state) ─► ft.ft03_account_totals
                    │
                    └─ stop with savepoint ─► /tmp/flink-savepoints/savepoint-<id> ─► resume from it
```

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job (reads from the consumer group's committed offsets) |
| [data/txn-1.txt](data/txn-1.txt) | Batch 1: 4 transactions, sent to Kafka topic `ft03.txn` before the stop |
| [data/txn-2.txt](data/txn-2.txt) | Batch 2: 3 transactions, sent while the job is stopped |

## Key SQL (full version in [job.sql](job.sql))

```sql
CREATE TABLE txn (...) WITH (
  'connector' = 'kafka', 'topic' = 'ft03.txn',
  'properties.group.id' = 'ft03',
  'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
  ...
);

INSERT INTO account_totals
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;
```

- `group-offsets`: start from the offsets this consumer group last committed to Kafka (Flink commits them after each completed checkpoint). With no committed offsets yet, `auto.offset.reset = earliest` starts from the first message. This is the usual setting in production.
- When the job is **restored from a savepoint**, Flink ignores the startup mode and uses the offsets stored in the savepoint.

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

**1. Send batch 1 and submit the job**

```powershell
docker exec kcat kcat -b broker:9092 -t ft03.txn -P -l "/examples/05. Fault Tolerance & Recovery/03-savepoint-stop-resume/data/txn-1.txt"
```

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/03-savepoint-stop-resume/job.sql"
```

**2. Check the result**

```powershell
'db.getSiblingDB("ft").ft03_account_totals.find().sort({_id:1}).forEach(x => print(x._id+"  count="+x.txn_count+"  total="+x.total_amount))' | docker exec -i mongo mongosh --quiet
```

```
A1001  count=2  total=150.00
A1002  count=1  total=250.00
A1003  count=1  total=75.00
```

**3. Find the job ID** (the `WARNING: Unknown module` lines can be ignored)

```powershell
docker compose exec jobmanager ./bin/flink list -r
```

```
------------------ Running/Restarting Jobs -------------------
30.11.2026 02:05:37 : 677a25173a6d8faecf0f4178ebd8ff30 : ft03-savepoint-stop-resume (RUNNING)
```

**4. Stop the job with a savepoint** (replace with the actual job ID)

```powershell
docker compose exec jobmanager ./bin/flink stop --savepointPath file:///tmp/flink-savepoints 677a25173a6d8faecf0f4178ebd8ff30
```

```
Savepoint completed. Path: file:/tmp/flink-savepoints/savepoint-677a25-020040033e6a
```

Write down the path. The job is now `FINISHED`. Unlike *Cancel Job*, `flink stop` first takes a savepoint with the state and the Kafka offsets, then shuts the job down cleanly.

**5. Send batch 2 while the job is stopped**

```powershell
docker exec kcat kcat -b broker:9092 -t ft03.txn -P -l "/examples/05. Fault Tolerance & Recovery/03-savepoint-stop-resume/data/txn-2.txt"
```

MongoDB does not change: nothing is running.

**6. First, the wrong way: start the job again without the savepoint**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/03-savepoint-stop-resume/job.sql"
```

Run the query from step 2:

```
A1001  count=1  total=200.00     ← should be 3 / 350.00
A1002  count=1  total=150.00     ← should be 2 / 400.00
A1003  count=1  total=75.00
A1004  count=1  total=500.00
```

The new job started from the committed Kafka offsets, so it read only batch 2. But it started with **empty state**: it no longer knew that A1001 already had 2 transactions. It counted from zero and overwrote the correct documents. **The Kafka offsets alone are not enough; the state is in the savepoint.**

Cancel this job: Flink UI → `ft03-savepoint-stop-resume` → Cancel Job.

**7. The right way: resume from the savepoint** (replace with the savepoint path from step 4)

```powershell
docker compose run --rm sql-client bin/sql-client.sh -D "execution.savepoint.path=file:/tmp/flink-savepoints/savepoint-677a25-020040033e6a" -f "/examples/05. Fault Tolerance & Recovery/03-savepoint-stop-resume/job.sql"
```

Keep the quotes around the `-D` value: without them, PowerShell splits the argument at the dots and the option is ignored.

Run the query from step 2:

```
A1001  count=3  total=350.00
A1002  count=2  total=400.00
A1003  count=1  total=75.00
A1004  count=1  total=500.00
```

All correct: the job restored the counts from the savepoint and read Kafka from the offsets stored in it, so it picked up exactly batch 2. The **Checkpoints** tab → *Overview* → **Latest Restore** shows the savepoint path.

**8. Stop the job**: Flink UI → `ft03-savepoint-stop-resume` → Cancel Job.

## Checkpoint vs savepoint

| | Checkpoint | Savepoint |
|---|---|---|
| Who takes it | Flink, automatically, at an interval | Manually, with `flink stop` / `flink savepoint` or the REST API |
| What for | Recovering from failures | Planned stops: upgrades, maintenance, moving a job, changing parallelism |
| Kept after the job ends | No, by default (see [case 4](../04-resume-from-checkpoint/README.md)) | Yes, until it is deleted |
| Resume with | Automatic restart | `execution.savepoint.path` when submitting |

## Summary

- To stop a stateful job and continue later, **stop it with a savepoint** and **resume from that savepoint**. Starting it fresh loses the state, even when the Kafka offsets are right.
- Resume with the **same SQL**. Changing the query (for example adding a column to the `GROUP BY`) changes the state the job keeps, and the savepoint may no longer fit.
- Why not simply re-read the topic from the beginning (`earliest-offset`)? That rebuilds the state only if Kafka still has every message. Topics keep messages for a limited time (7 days by default), and re-reading months of data is slow.
