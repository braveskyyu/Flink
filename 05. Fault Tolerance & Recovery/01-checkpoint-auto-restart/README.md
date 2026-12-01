<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-01 Checkpoint and automatic restart

[⬆ Examples home](../../README.md) | [05. Fault Tolerance & Recovery](../README.md)

**Scenario**: a job keeps a running transaction count and total per account. The TaskManager running it crashes. Flink restarts the job by itself from the latest checkpoint, and the totals are still right: nothing is lost and nothing is counted twice.

```
ft01.txn ─► GROUP BY acct_no (state) ─► ft.ft01_account_totals
                    │
                    └─ checkpoint every 30 s ─► /tmp/flink-checkpoints/<job id>/chk-<n>
```

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job, with checkpointing and a restart strategy |
| [data/txn-1.txt](data/txn-1.txt) | Batch 1: 6 transactions, sent to Kafka topic `ft01.txn` |
| [data/txn-2.txt](data/txn-2.txt) | Batch 2: 3 transactions, sent just before the crash |
| [data/txn-3.txt](data/txn-3.txt) | Batch 3: 2 transactions, sent after the recovery |

## Key SQL (full version in [job.sql](job.sql))

```sql
SET 'execution.checkpointing.interval' = '30s';

SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '10';
SET 'restart-strategy.fixed-delay.delay' = '10 s';

INSERT INTO account_totals
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;
```

- **Checkpoint every 30 s**: each checkpoint stores the Kafka offsets read so far **and** the count and total per account, taken at the same point in the stream.
- **Restart strategy**: when a task fails, restart the job up to 10 times, 10 seconds apart. Each restart starts from the latest completed checkpoint.
- **Upsert sink** (`PRIMARY KEY (acct_no)`): results that are written again after a restart simply overwrite the same document.

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

> ⚠️ Step 5 stops the TaskManager, which stops **every** running job. Cancel other jobs first.

**1. Send batch 1 and submit the job**

```powershell
docker exec kcat kcat -b broker:9092 -t ft01.txn -P -l "/examples/05. Fault Tolerance & Recovery/01-checkpoint-auto-restart/data/txn-1.txt"
```

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/01-checkpoint-auto-restart/job.sql"
```

**2. Check the result**

```powershell
'db.getSiblingDB("ft").ft01_account_totals.find().sort({_id:1}).forEach(x => print(x._id+"  count="+x.txn_count+"  total="+x.total_amount))' | docker exec -i mongo mongosh --quiet
```

```
A1001  count=3  total=200.00
A1002  count=2  total=400.00
A1003  count=1  total=75.00
```

**3. Wait for a checkpoint**: Flink UI (<http://localhost:8081>) → `ft01-checkpoint-auto-restart` → **Checkpoints** tab. Wait until a new checkpoint shows as completed; the next one follows 30 seconds later.

**4. Right after a checkpoint completes, send batch 2** and run the query from step 2 again

```powershell
docker exec kcat kcat -b broker:9092 -t ft01.txn -P -l "/examples/05. Fault Tolerance & Recovery/01-checkpoint-auto-restart/data/txn-2.txt"
```

```
A1001  count=4  total=400.00
A1002  count=2  total=400.00
A1003  count=2  total=100.00
A1004  count=1  total=500.00
```

**5. Crash the TaskManager**, quickly, before the next checkpoint (within 30 seconds of the last one)

```powershell
docker compose kill taskmanager
```

The last completed checkpoint was taken **before** batch 2, so batch 2 is now in MongoDB but not in any checkpoint.

**6. Watch the job in the Flink UI**

- It stays `RUNNING` for up to about 50 seconds: that is how long the JobManager waits for a heartbeat before it decides the TaskManager is gone.
- Then it changes to `RESTARTING`. Every 10 seconds Flink tries to restart, and the attempt fails because there is no TaskManager (no free slot). The **Exceptions** tab shows:

```
org.apache.flink.runtime.jobmaster.JobMasterException: TaskManager with id ... is no longer reachable.
... NoResourceAvailableException: Could not acquire the minimum required resources.
```

**7. Start the TaskManager again**

```powershell
docker compose start taskmanager
```

Within about 30 seconds the job is `RUNNING` again. In the **Checkpoints** tab → *Overview*, **Latest Restore** shows the checkpoint it was restored from, e.g. `chk-2`.

**8. Check the result again** (query from step 2)

```
A1001  count=4  total=400.00
A1002  count=2  total=400.00
A1003  count=2  total=100.00
A1004  count=1  total=500.00
```

The same as in step 4. What happened in between:

1. The job went back to the checkpoint from **before** batch 2: the counts per account and the Kafka offsets were both reset to that point.
2. The source read batch 2 **again** from Kafka, and the counts were updated again from the checkpoint values.
3. The results were written to MongoDB again and overwrote the documents with the same values.

So batch 2 was processed twice by the source, but it is counted **once**: A1001 is `count=4`, not 5.

**9. Send batch 3** and run the query again: the job carries on normally.

```powershell
docker exec kcat kcat -b broker:9092 -t ft01.txn -P -l "/examples/05. Fault Tolerance & Recovery/01-checkpoint-auto-restart/data/txn-3.txt"
```

```
A1001  count=4  total=400.00
A1002  count=3  total=500.00
A1003  count=2  total=100.00
A1004  count=2  total=800.00
```

**10. Stop the job**: Flink UI → `ft01-checkpoint-auto-restart` → Cancel Job.

## Summary

- A checkpoint saves the **position in Kafka** and the **state** together. After a failure both go back to the same point, so the state counts every message exactly once.
- Messages after the checkpoint are **replayed**. The sink must cope with seeing some results again; an upsert sink does.
- If the TaskManager does not come back before the restart attempts run out (here 10 × 10 s), the job is marked `FAILED`. If the job keeps its checkpoints (see [case 4](../04-resume-from-checkpoint/README.md)), it can then be resumed from the last one by hand.
- Without checkpointing, Flink does not restart a failed job at all (the default restart strategy is then `none`).
