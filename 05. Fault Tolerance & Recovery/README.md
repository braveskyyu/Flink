<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05. Fault Tolerance & Recovery

[⬆ Examples home](../README.md)

What happens to a running Flink job when something goes wrong, and how it gets back to the right result: automatic restarts from checkpoints, restart strategies, savepoints for planned stops, and resuming after the JobManager itself is lost. All 4 cases use the same simple job (a running transaction count and total per account), so you can focus on what happens around it.

```
sample data ─(kcat)─► Kafka topic ─► Flink SQL job (with state) ─► MongoDB (database ft)
                                          │
                                          └─ checkpoints / savepoints ─► /tmp/flink-checkpoints, /tmp/flink-savepoints
```

## The 4 cases

| # | Folder | What goes wrong | What you learn |
|---|---|---|---|
| 1 | [01-checkpoint-auto-restart](01-checkpoint-auto-restart/README.md) | A TaskManager crashes | Checkpoints, automatic restart, replay without double counting |
| 2 | [02-restart-strategy](02-restart-strategy/README.md) | One bad message makes the job fail again and again | Restart strategies, why restarts cannot fix bad data, a dead letter collection with `TRY_CAST` |
| 3 | [03-savepoint-stop-resume](03-savepoint-stop-resume/README.md) | You need to stop the job (e.g. for an upgrade) | Stop with a savepoint and resume from it; why Kafka offsets alone are not enough |
| 4 | [04-resume-from-checkpoint](04-resume-from-checkpoint/README.md) | The JobManager crashes and the job is gone | Retained checkpoints and resuming from one by hand |

**Suggested order**: 1 → 2 → 3 → 4.

## Key ideas

| Term | What it is |
|---|---|
| **State** | What a job remembers between events, e.g. the running count per account. It lives in the TaskManager. |
| **Checkpoint** | A snapshot Flink takes **automatically** at a fixed interval: the Kafka offsets the source has read up to, plus the state of every operator, taken consistently at the same point in the stream. Used to recover from failures. |
| **Restart strategy** | What Flink does when a task fails: restart the job from the latest checkpoint, how often, and when to give up. |
| **Savepoint** | The same kind of snapshot, but taken **by you**, on purpose, to stop a job and start it again later (upgrades, maintenance, moving to another cluster). |
| **Retained checkpoint** | A checkpoint that is kept on disk after the job stops, so it can be used like a savepoint. |
| **High availability (HA)** | In production, a standby JobManager plus ZooKeeper or Kubernetes takes over automatically when the JobManager fails. This local setup has no HA, which is why case 4 resumes by hand. |

### Restart strategies

| Strategy | Behaviour |
|---|---|
| `fixed-delay` | Restart up to N times, waiting a fixed time between attempts (used in cases 1 and 2) |
| `exponential-delay` | Wait longer after each failure, up to a maximum. The default when checkpointing is enabled. |
| `failure-rate` | Keep restarting, but give up when there are too many failures within a time interval |
| `none` | Do not restart; the job fails immediately. The default when checkpointing is **not** enabled. |

Set them in `job.sql`, for example:

```sql
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '3';
SET 'restart-strategy.fixed-delay.delay' = '5 s';
```

### Is anything lost or counted twice?

After a failure, Flink resets **both** the Kafka offsets and the state to the same checkpoint, then re-reads the messages that came after it. The state therefore counts every message exactly once.

What reaches MongoDB depends on the sink: the MongoDB sink writes **at least once**, so after a restart some results are written again. All jobs here write with a primary key (upsert), so writing the same result twice just overwrites the document with the same value: the final result is correct. A sink that only appends rows (no primary key) could get duplicates.

## Before you start

The environment must be running; see [Installation](../README.md#installation) on the examples home page. All commands are run from the **examples folder** (the one that contains `docker-compose.yml`).

**Checkpoint storage**: in `docker-compose.yml`, the JobManager and the TaskManager share a Docker volume mounted at `/tmp`, and `state.checkpoints.dir` is `file:///tmp/flink-checkpoints`. Both processes must see the same directory; in production this is HDFS, S3 or another shared file system.

> ⚠️ Cases 1 and 4 stop the TaskManager or the JobManager. That also stops **every other job** running on the cluster. Cancel other jobs first.

## Output: MongoDB database `ft`

| Case | Topic | Collection |
|---|---|---|
| 01 | `ft01.txn` | `ft01_account_totals` |
| 02 | `ft02.txn` | `ft02_account_totals`, `ft02_account_totals_fixed`, `ft02_bad_txn` |
| 03 | `ft03.txn` | `ft03_account_totals` |
| 04 | `ft04.txn` | `ft04_account_totals` |

Every collection has one document per account; the account number is the document `_id`.

## Useful commands

Show the running jobs and their IDs (the `WARNING: Unknown module` lines can be ignored):

```powershell
docker compose exec jobmanager ./bin/flink list -r
```

In the Flink UI (<http://localhost:8081>), open a job and look at:

- **Checkpoints** tab: completed checkpoints, and under *Overview*, **Latest Restore** (which checkpoint or savepoint the job was restored from)
- **Exceptions** tab: every failure, with the root cause

## Running a case again (clean slate)

Stop the job, then delete the case's topic and collections (replace `ft01` with the case number):

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic ft01.txn
```

```powershell
'db.getSiblingDB("ft").getCollectionNames().filter(n => n.startsWith("ft01")).forEach(n => db.getSiblingDB("ft")[n].drop())' | docker exec -i mongo mongosh --quiet
```

Cases 3 and 4 commit Kafka offsets for their consumer group; delete the group too so the job starts from the beginning:

```powershell
docker exec broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --delete --group ft03
```
