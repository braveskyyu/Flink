<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-04 Resume from a retained checkpoint after a JobManager crash

[⬆ Examples home](../../README.md) | [05. Fault Tolerance & Recovery](../README.md)

**Scenario**: the JobManager crashes. This local cluster has no high availability (HA), so when the JobManager comes back the job is simply gone. Its last checkpoint is still on disk, and the job can be resumed from it by hand, without losing the totals.

```
ft04.txn ─► GROUP BY acct_no (state) ─► ft.ft04_account_totals
                    │
                    └─ checkpoint every 10 s ─► /tmp/flink-checkpoints/<job id>/chk-<n> ─► resume from it
```

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job, with checkpoints retained on cancellation |
| [data/txn-1.txt](data/txn-1.txt) | Batch 1: 4 transactions, sent to Kafka topic `ft04.txn` before the crash |
| [data/txn-2.txt](data/txn-2.txt) | Batch 2: 3 transactions, sent while the job is gone |

## Key SQL (full version in [job.sql](job.sql))

```sql
SET 'execution.checkpointing.interval' = '10s';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
```

- By default Flink deletes a job's checkpoints when the job is cancelled. `RETAIN_ON_CANCELLATION` keeps the latest one, so it can be used like a savepoint.
- When the JobManager **crashes**, nothing cleans up, so the checkpoint files are left on disk anyway.

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

> ⚠️ Step 3 stops the JobManager, which ends **every** running job. Cancel other jobs first.

**1. Send batch 1 and submit the job**

```powershell
docker exec kcat kcat -b broker:9092 -t ft04.txn -P -l "/examples/05. Fault Tolerance & Recovery/04-resume-from-checkpoint/data/txn-1.txt"
```

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/04-resume-from-checkpoint/job.sql"
```

**2. Check the result, and wait for a checkpoint** (Flink UI → `ft04-resume-from-checkpoint` → **Checkpoints**; one completes every 10 seconds)

```powershell
'db.getSiblingDB("ft").ft04_account_totals.find().sort({_id:1}).forEach(x => print(x._id+"  count="+x.txn_count+"  total="+x.total_amount))' | docker exec -i mongo mongosh --quiet
```

```
A1001  count=2  total=150.00
A1002  count=1  total=250.00
A1003  count=1  total=75.00
```

**3. Crash the JobManager and start it again**

```powershell
docker compose kill jobmanager
```

```powershell
docker compose start jobmanager
```

Within about a minute the Flink UI is back, the TaskManager has registered again, and the **job list is empty**. Without HA, the new JobManager knows nothing about the old job.

**4. Find the latest checkpoint**

```powershell
docker compose exec jobmanager sh -c "ls -dt /tmp/flink-checkpoints/*/chk-* | head -1"
```

```
/tmp/flink-checkpoints/f88867ee3015993c7aad3493b3309da6/chk-2
```

The folder name is the old job ID and `chk-2` is checkpoint number 2. The command shows the most recently written checkpoint of any job; check that the job ID matches the one shown in the Flink UI.

**5. Send batch 2 while the job is gone**

```powershell
docker exec kcat kcat -b broker:9092 -t ft04.txn -P -l "/examples/05. Fault Tolerance & Recovery/04-resume-from-checkpoint/data/txn-2.txt"
```

**6. Resume from the checkpoint** (replace with the path from step 4, with `file:` in front)

```powershell
docker compose run --rm sql-client bin/sql-client.sh -D "execution.savepoint.path=file:/tmp/flink-checkpoints/f88867ee3015993c7aad3493b3309da6/chk-2" -f "/examples/05. Fault Tolerance & Recovery/04-resume-from-checkpoint/job.sql"
```

The option is called `execution.savepoint.path`, but it accepts a retained checkpoint as well. Keep the quotes around the `-D` value.

Run the query from step 2:

```
A1001  count=3  total=350.00
A1002  count=1  total=250.00
A1003  count=2  total=100.00
A1004  count=1  total=500.00
```

The counts from batch 1 came back from the checkpoint, and batch 2 was added on top.

**7. Cancel the job and check that the checkpoint is kept**

Flink UI → `ft04-resume-from-checkpoint` → Cancel Job, then run the command from step 4 again. It now shows a checkpoint of the new job ID: because of `RETAIN_ON_CANCELLATION` it was not deleted, and the job could be resumed from it again.

## Summary

| Failure | Who recovers the job | Case |
|---|---|---|
| A task or TaskManager fails | Flink, automatically, from the latest checkpoint | [01](../01-checkpoint-auto-restart/README.md) |
| The JobManager fails, **with** HA | Flink, automatically: a standby JobManager takes over and restores the jobs from their latest checkpoints | (needs ZooKeeper or Kubernetes) |
| The JobManager fails, **without** HA | Manually, from a retained checkpoint | 04 |
| Planned stop | Manually, from a savepoint | [03](../03-savepoint-stop-resume/README.md) |

In production, run the JobManager with HA and keep checkpoints on shared storage (HDFS, S3, NFS), so that a JobManager failure is handled like a TaskManager failure. Retained checkpoints are still useful as a last resort.
