<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-05 Monitoring and troubleshooting

[⬆ Examples home](../../README.md) | [05. Fault Tolerance & Recovery](../README.md)

**Scenario**: transactions arrive at 5,000 per second. A job keeps a running count and total per account in MongoDB. The job is `RUNNING` and shows no error, but the totals in MongoDB fall further and further behind. This case shows how to find out **that** it is behind, **where** the bottleneck is and **why**, how to fix it, and how to check that the job has caught up.

```
generate.sql ─(5,000/s)─► ft05.txn ─► Source ─► GROUP BY acct_no ─► MongoDB  ft.ft05_account_totals
                                         │              │
                              Backpressured: 99%    Busy: 100%   ← the bottleneck
```

## Files

| File | Purpose |
|---|---|
| [generate.sql](generate.sql) | Test data: a Flink job that writes 5,000 random transactions per second to `ft05.txn` with the built-in `datagen` connector, until it is cancelled |
| [job.sql](job.sql) | The job with a performance problem built in |
| [job-fixed.sql](job-fixed.sql) | The same job with the problem fixed |

## Where to look

| Question | Where |
|---|---|
| Is the job keeping up? | **Consumer lag**: messages in Kafka that the job has not read yet. `kafka-consumer-groups.sh --describe`, or Kafka UI → Consumers |
| Which task is the bottleneck? | Flink UI → job → the boxes of the job graph: **Backpressured** and **Busy** |
| How fast is it? | Flink UI → click a box → **Metrics** tab, or the REST API |
| Are checkpoints healthy? | Flink UI → job → **Checkpoints** → History: duration, size, failures |
| Why did it fail or restart? | Flink UI → job → **Exceptions** ([05-02](../02-restart-strategy/README.md)) |
| Why are window results missing? | Flink UI → click a box → **Watermarks** ([04-10](../../04.%20Aggregations/10-watermark-late-data/README.md)) |
| Everything else | TaskManager log: Flink UI → Task Managers → Logs, or `docker compose logs taskmanager` |

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

> ⚠️ This case uses 2 of the 3 task slots for about 10 minutes, and the generator keeps writing to Kafka until it is cancelled (step 9).

**1. Create the topic and start the generator**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ft05.txn --partitions 3
```

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/05-monitoring-troubleshooting/generate.sql"
```

**2. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/05-monitoring-troubleshooting/job.sql"
```

**3. The symptom: consumer lag keeps growing**

Run this a few times, about a minute apart:

```powershell
docker exec broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group ft05
```

About 1.5 minutes after the start:

```
Consumer group 'ft05' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
ft05            ft05.txn        0          72447           178102          105655          -               -               -
ft05            ft05.txn        2          75764           199280          123516          -               -               -
ft05            ft05.txn        1          70249           187618          117369          -               -               -
```

About one minute later:

```
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
ft05            ft05.txn        0          117954          286228          168274          -               -               -
ft05            ft05.txn        2          106691          309473          202782          -               -               -
ft05            ft05.txn        1          106024          294299          188275          -               -               -
```

| Column | Meaning |
|---|---|
| `CURRENT-OFFSET` | How far the job has read, as committed by its last checkpoint |
| `LOG-END-OFFSET` | How many messages are in the partition |
| `LAG` | The difference: messages not yet processed |

The total lag went from 346,540 to 559,331 in about a minute: the job processes fewer messages than arrive, so it falls further behind all the time.

*Consumer group 'ft05' has no active members* is normal for Flink: it reads the partitions directly and only uses the consumer group to store its offsets.

The same numbers are in Kafka UI (<http://localhost:8080>) → **Consumers** → `ft05` → *Total lag*. *State* `EMPTY` and *Members* `0` there have the same reason.

Two things to know about this lag:

- Flink commits offsets to Kafka **only when a checkpoint completes** (every 10 s here). Without checkpointing, there is no lag to see at all.
- So even a healthy job shows a lag of up to *messages per second × checkpoint interval* (here up to 50,000). What matters is whether the lag **keeps growing**.

**4. Find the bottleneck**: Flink UI (<http://localhost:8081>) → `ft05-monitoring`

The job graph has two boxes (two **tasks**: operators that are connected without a shuffle run together in one task):

| Box | Backpressured (max) | Busy (max) |
|---|---|---|
| `Source: txn[1] -> Calc[2]` | **99–100%** | 0–1% |
| `GroupAggregate[4] -> ConstraintEnforcer[5] -> account_totals[5]: Writer` | 0% | **100%** |

- **Busy**: the share of time the task is working on records.
- **Backpressured**: the share of time the task cannot send its output, because the next task does not take it fast enough.

Read it from the source towards the sink: **the bottleneck is the first task that is busy and not backpressured.** Here the source is not slow; it waits for the aggregation and MongoDB writer task, which is busy all the time.

To see it per parallel instance: click the box → **BackPressure** tab.

**5. Measure the throughput** (optional)

Click a box → **Metrics** tab → *Add metric* → e.g. `numRecordsInPerSecond`. The same numbers from the REST API, which is also what monitoring tools use:

```powershell
$job = (Invoke-RestMethod http://localhost:8081/jobs/overview).jobs | Where-Object { $_.name -eq 'ft05-monitoring' -and $_.state -eq 'RUNNING' }
foreach ($v in (Invoke-RestMethod "http://localhost:8081/jobs/$($job.jid)").vertices) { $m = @{}; foreach ($x in (Invoke-RestMethod "http://localhost:8081/jobs/$($job.jid)/vertices/$($v.id)/subtasks/metrics?get=busyTimeMsPerSecond,backPressuredTimeMsPerSecond,numRecordsInPerSecond,numRecordsOutPerSecond&agg=max")) { $m[$x.id] = [double]$x.max }; [pscustomobject]@{ Task = $v.name.Substring(0, 25); 'Busy %' = [math]::Round($m.busyTimeMsPerSecond / 10); 'Backpressured %' = [math]::Round($m.backPressuredTimeMsPerSecond / 10); 'Records/s' = [math]::Round([math]::Max($m.numRecordsInPerSecond, $m.numRecordsOutPerSecond)) } }
```

```
Task                      Busy % Backpressured % Records/s
----                      ------ --------------- ---------
Source: txn[1] -> Calc[2]      1              99      1936
GroupAggregate[4] -> Cons    100               0      2139
```

About 2,000 records per second, while 5,000 arrive. The rates are averages over the last minute, so they react slowly; the exact numbers depend on the machine. (Records are only counted **between** tasks: in the Metrics tab and the table under the job graph, the source shows no records received and the sink no records sent.)

**6. Look at the checkpoints**: job → **Checkpoints** → **History**

Every checkpoint takes **3 to 7 seconds**, although the state is only about 70 KB. After the fix (step 8) the same checkpoints take a few dozen milliseconds.

A checkpoint barrier travels through the job **with the data**. Under backpressure the buffers between tasks are full, and the barrier waits behind all the records in front of it. Checkpoints that get slower and slower, or time out, are often the first visible sign of backpressure.

**7. Find the cause**

The busy task contains the aggregation and the MongoDB writer. The aggregation is a simple `COUNT` / `SUM`, so look at the sink in [job.sql](job.sql):

```sql
  'sink.buffer-flush.max-rows' = '1'
```

The MongoDB sink normally collects rows and writes them in batches: up to `1000` rows (`sink.buffer-flush.max-rows`) or every `1s` (`sink.buffer-flush.interval`), whichever comes first. With `1`, every single update is a separate request to MongoDB, and the job spends its time waiting for MongoDB.

**8. Fix it: stop with a savepoint, resume with the fixed job**

The job has state (the count per account), so it must not just be cancelled and started again ([05-03](../03-savepoint-stop-resume/README.md)). Find the job ID:

```powershell
docker compose exec jobmanager ./bin/flink list -r
```

Stop `ft05-monitoring` with a savepoint (replace with the actual job ID; not the ID of `ft05-generator`):

```powershell
docker compose exec jobmanager ./bin/flink stop --savepointPath file:///tmp/flink-savepoints <job ID>
```

```
Savepoint completed. Path: file:/tmp/flink-savepoints/savepoint-feefe7-076aa3a841da
```

Resume from it with [job-fixed.sql](job-fixed.sql), the same job without that sink option (replace with the actual savepoint path):

```powershell
docker compose run --rm sql-client bin/sql-client.sh -D "execution.savepoint.path=file:/tmp/flink-savepoints/savepoint-feefe7-076aa3a841da" -f "/examples/05. Fault Tolerance & Recovery/05-monitoring-troubleshooting/job-fixed.sql"
```

Only a connector option changed and the query is the same, so the state in the savepoint still fits (this was tested: the job resumed with all counts).

**9. Check that it has caught up**, with the commands of steps 3 to 6

| | Before (job.sql) | After (job-fixed.sql) |
|---|---|---|
| Records per second | ~2,000 | 8,000–13,000 while catching up, then 5,000 (everything that arrives) |
| Consumer lag | growing all the time | back to between 0 and 50,000 after about 2 minutes |
| Source: Backpressured | ~99% | 0% once caught up |
| GroupAggregate: Busy | 100% | ~30% once caught up |
| Checkpoint duration | 3–7 s | a few dozen ms |

These are the numbers from the test, where the job had been behind for about 4 minutes before the fix.

Then stop both jobs: Flink UI → `ft05-generator` → Cancel Job, and `ft05-monitoring` → Cancel Job. **Do not forget the generator**: it keeps writing 5,000 messages per second.

In the test, after stopping the generator and letting the job finish: 3,235,000 messages in the topic, and the counts of all 1,000 accounts in MongoDB added up to exactly 3,235,000. Nothing was lost or counted twice across the savepoint.

## What usually causes backpressure

| Cause | Symptom | Typical fix |
|---|---|---|
| A slow sink (one write per row, a slow or remote database) | The task with the sink is busy | Batch writes; more sink parallelism; a faster target |
| Not enough parallelism | Every task of the job is busy | Increase the parallelism (up to the number of Kafka partitions for the source); resume from a savepoint |
| Data skew: one key gets most of the data | One parallel instance busy, the others idle: **Data Skew** in the job graph, **BackPressure** tab per subtask | A different key, or pre-aggregating before the hot key |
| Large state on disk (RocksDB) | Busy, slow checkpoints, high disk use | More memory for the state backend; state TTL ([04-09](../../04.%20Aggregations/09-state-ttl/README.md)) |

## Summary

- A job can be `RUNNING` without errors and still be **useless**: watch the **consumer lag**, and alert when it keeps growing.
- The bottleneck is the first task, from the source onwards, that is **busy and not backpressured**.
- Slow and growing checkpoint durations are an early sign of backpressure.
- To change a stateful job, stop it with a savepoint and resume from it.
