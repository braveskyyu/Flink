<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05. Fault Tolerance & Recovery

[⬆ Examples home](../README.md)

What happens to a running Flink job when something goes wrong, and how it gets back to the right result: automatic restarts from checkpoints, restart strategies, savepoints for planned stops, resuming after the JobManager itself is lost, monitoring a job that falls behind, end-to-end exactly-once output, and idempotent writes. Cases 1 to 5 use the same simple job (a running transaction count and total per account), so the focus stays on what happens around it.

```
sample data ─(kcat)─► Kafka topic ─► Flink SQL job (with state) ─► MongoDB (database ft)
                                          │
                                          └─ checkpoints / savepoints ─► /tmp/flink-checkpoints, /tmp/flink-savepoints
```

## The 7 cases

| # | Folder | What goes wrong | What it covers |
|---|---|---|---|
| 1 | [01-checkpoint-auto-restart](01-checkpoint-auto-restart/README.md) | A TaskManager crashes | Checkpoints, automatic restart, replay without double counting |
| 2 | [02-restart-strategy](02-restart-strategy/README.md) | One bad message makes the job fail again and again | Restart strategies, why restarts cannot fix bad data, a dead letter collection with `TRY_CAST` |
| 3 | [03-savepoint-stop-resume](03-savepoint-stop-resume/README.md) | The job has to be stopped (e.g. for an upgrade) | Stop with a savepoint and resume from it; why Kafka offsets alone are not enough |
| 4 | [04-resume-from-checkpoint](04-resume-from-checkpoint/README.md) | The JobManager crashes and the job is gone | Retained checkpoints and resuming from one by hand |
| 5 | [05-monitoring-troubleshooting](05-monitoring-troubleshooting/README.md) | The job is running but falls further and further behind | Consumer lag, backpressure, busy tasks, slow checkpoints; finding the bottleneck and fixing it |
| 6 | [06-end-to-end-exactly-once](06-end-to-end-exactly-once/README.md) | Downstream systems receive some records twice after a crash | At-least-once vs exactly-once Kafka sinks, Kafka transactions, `read_committed` |
| 7 | [07-idempotent-writes](07-idempotent-writes/README.md) | Rows written again after a crash create duplicates in MongoDB | Idempotent writes: why the sink key decides, and which keys work |

## Key ideas

| Term | What it is |
|---|---|
| **State** | What a job remembers between events, e.g. the running count per account. It lives in the TaskManager. |
| **Checkpoint** | A snapshot Flink takes **automatically** at a fixed interval: the Kafka offsets the source has read up to, plus the state of every operator, taken consistently at the same point in the stream. Used to recover from failures. |
| **Restart strategy** | What Flink does when a task fails: restart the job from the latest checkpoint, how often, and when to give up. |
| **Savepoint** | The same kind of snapshot, but taken **manually**, on purpose, to stop a job and start it again later (upgrades, maintenance, moving to another cluster). |
| **Retained checkpoint** | A checkpoint that is kept on disk after the job stops, so it can be used like a savepoint. |
| **High availability (HA)** | In production, a standby JobManager plus ZooKeeper or Kubernetes takes over automatically when the JobManager fails. This local setup has no HA, which is why case 4 resumes by hand. |

### Is anything lost or counted twice?

After a failure, Flink resets **both** the Kafka offsets and the state to the same checkpoint, then re-reads the messages that came after it. The state therefore counts every message exactly once.

What reaches MongoDB depends on the sink: the MongoDB sink writes **at least once**, so after a restart some results are written again. The jobs of cases 1 to 5 write with a primary key (upsert), so writing the same result twice just overwrites the document with the same value: the final result is correct (the writes are **idempotent**). A sink without a primary key, or with a key that changes when a row is processed again, gets duplicates: [case 7](07-idempotent-writes/README.md) shows both.

## Settings reference

The examples set these per job with `SET` at the top of `job.sql`; only the checkpoint directory is set for the whole cluster, in `docker-compose.yml` under `FLINK_PROPERTIES`. Defaults are for Flink 1.20.

### Checkpoint

| Setting | Default | What it does | Used here |
|---|---|---|---|
| `execution.checkpointing.interval` | none (checkpointing **off**) | Take a checkpoint this often. Checkpoints are taken on schedule even when no new data arrives; they are only enabled when this is set. | `30s` (cases 1, 6, 7), `10s` (cases 2–5) |
| `execution.checkpointing.mode` | `EXACTLY_ONCE` | `EXACTLY_ONCE` or `AT_LEAST_ONCE`: whether the state may count a message twice after a recovery | default |
| `execution.checkpointing.timeout` | `10 min` | A checkpoint that takes longer is discarded and counts as failed | default |
| `execution.checkpointing.min-pause` | `0 ms` | Minimum time between the end of one checkpoint and the start of the next, so a slow checkpoint leaves time for processing | default |
| `execution.checkpointing.max-concurrent-checkpoints` | `1` | How many checkpoints may be in progress at the same time. With 1, the next one waits until the current one is done. | default |
| `execution.checkpointing.tolerable-failed-checkpoints` | `0` | How many failed checkpoints in a row are tolerated before the job itself fails | default |
| `execution.checkpointing.externalized-checkpoint-retention` | `NO_EXTERNALIZED_CHECKPOINTS` | Whether checkpoints are kept after the job ends: `RETAIN_ON_CANCELLATION` keeps them, `DELETE_ON_CANCELLATION` deletes them on cancel | `RETAIN_ON_CANCELLATION` (case 4) |
| `execution.checkpointing.num-retained` | `1` | How many completed checkpoints are kept on disk; older ones are deleted, so the folder holds only the latest `chk-<n>` | default |
| `execution.checkpointing.dir` (older name: `state.checkpoints.dir`) | none | Where checkpoints are written, as `<dir>/<job id>/chk-<n>`. Must be visible to the JobManager and every TaskManager. | `file:///tmp/flink-checkpoints` (cluster setting) |

To see checkpoints at work, open the job in the Flink UI and look at **Checkpoints → History**: a new entry every interval, with its duration and size.

### Restart strategy

What Flink does when a task fails. Every restart goes back to the latest completed checkpoint.

| `restart-strategy.type` | Behaviour | Its settings (default) |
|---|---|---|
| `fixed-delay` | Restart up to N times, waiting a fixed time between attempts; then the job fails | `restart-strategy.fixed-delay.attempts` (`1`), `restart-strategy.fixed-delay.delay` (`1 s`) |
| `exponential-delay` | Keep restarting, waiting longer after each failure (about 1 s, 1.5 s, 2.25 s, … up to the maximum). **The default when checkpointing is on.** | `restart-strategy.exponential-delay.initial-backoff` (`1 s`), `.max-backoff` (`1 min`), `.backoff-multiplier` (`1.5`), `.jitter-factor` (`0.1`), `.reset-backoff-threshold` (`1 h`: after this long without a failure, the wait starts again from the initial value), `.attempts-before-reset-backoff` (infinite) |
| `failure-rate` | Keep restarting, but fail the job when there are too many failures within a time interval | `restart-strategy.failure-rate.max-failures-per-interval` (`1`), `.failure-rate-interval` (`1 min`), `.delay` (`1 s`) |
| `none` (also `disable`, `off`) | Do not restart; the job fails immediately. **The default when checkpointing is off.** | |

Cases 1 and 2 use `fixed-delay`:

```sql
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '3';
SET 'restart-strategy.fixed-delay.delay' = '5 s';
```

The JobManager log shows every state change of the job, also after it has ended:

```powershell
docker compose logs jobmanager | Select-String "switched from state"
```

With the settings above and a message that always fails (case 2), the job goes `RUNNING → RESTARTING`, waits 5 s, `RESTARTING → RUNNING`, three times, then `RUNNING → FAILING → FAILED`.

### Savepoint

| Action | Command |
|---|---|
| Take a savepoint and stop the job | `docker compose exec jobmanager ./bin/flink stop --savepointPath file:///tmp/flink-savepoints <job id>` |
| Take a savepoint and keep the job running | `docker compose exec jobmanager ./bin/flink savepoint <job id> file:///tmp/flink-savepoints` |
| Start a job from a savepoint (or a retained checkpoint) | `docker compose run --rm sql-client bin/sql-client.sh -D "execution.savepoint.path=<path>" -f <job.sql>` |

- `execution.savepoint.path` is the name used in these examples; Flink 1.20 also accepts the newer name `execution.state-recovery.path`. In PowerShell, keep the quotes around the `-D` value.
- `execution.state-recovery.ignore-unclaimed-state` (default `false`): when the new job no longer has an operator for some of the state in the savepoint (for example after changing the query), the start fails unless this is `true`, in which case that state is dropped.
- *Cancel Job* in the Flink UI (or `flink cancel`) stops the job **without** a savepoint.

### Kafka source: where to start reading

| Setting | What it does | Used here |
|---|---|---|
| `properties.group.id` | Kafka consumer group. After each completed checkpoint, Flink commits the offsets it has read up to under this group. | `ft01` … `ft07` |
| `scan.startup.mode` | Where a **fresh** job starts: `group-offsets` (default: the group's committed offsets), `earliest-offset`, `latest-offset`, `timestamp`, `specific-offsets` | `earliest-offset` (cases 1, 2, 6, 7), `group-offsets` (cases 3, 4, 5) |
| `properties.auto.offset.reset` | With `group-offsets`: where to start when the group has no committed offsets yet. `earliest` = from the first message. | `earliest` (cases 3, 4, 5) |

Check what a group has committed (`LAG` = messages not read yet):

```powershell
docker exec broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group ft03
```

### Which start position wins?

| How the job starts | Kafka offsets come from | State |
|---|---|---|
| Automatic restart after a failure | The latest checkpoint | From the latest checkpoint |
| Submitted with `execution.savepoint.path` | The savepoint or checkpoint | From the savepoint or checkpoint |
| Submitted without it (fresh start) | `scan.startup.mode` (and the committed group offsets) | **Empty** |

When a job is restored, `scan.startup.mode` is ignored. This is why case 3 shows that the right offsets alone are not enough: a fresh start continues from the committed offsets, but the running totals start again from zero.

## Prerequisites

The environment must be running; see [Installation](../README.md#installation) on the examples home page. All commands are run in **Windows PowerShell** (not cmd), from the **examples folder** (the one that contains `docker-compose.yml`).

**Checkpoint storage**: in `docker-compose.yml`, the JobManager and the TaskManager share a Docker volume mounted at `/tmp`, and `state.checkpoints.dir` is `file:///tmp/flink-checkpoints`. Both processes must see the same directory; in production this is HDFS, S3 or another shared file system.

> ⚠️ Cases 1, 4, 6 and 7 stop the TaskManager or the JobManager. That also stops **every other job** running on the cluster. Cancel other jobs first.

## Output: MongoDB database `ft`

| Case | Topic | Collection |
|---|---|---|
| 01 | `ft01.txn` | `ft01_account_totals` |
| 02 | `ft02.txn` | `ft02_account_totals`, `ft02_account_totals_fixed`, `ft02_bad_txn` |
| 03 | `ft03.txn` | `ft03_account_totals` |
| 04 | `ft04.txn` | `ft04_account_totals` |
| 05 | `ft05.txn` | `ft05_account_totals` |
| 06 | `ft06.txn`; output topics `ft06.txn-checked-alo`, `ft06.txn-checked-eo` | none (the output goes to Kafka) |
| 07 | `ft07.txn` | `ft07_txn_append`, `ft07_txn_upsert`, `ft07_txn_uuid_key` |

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
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic ft01.txn --if-exists
```

Case 6 also has two output topics, `ft06.txn-checked-alo` and `ft06.txn-checked-eo`: delete them the same way. In case 5, also cancel the generator job `ft05-generator` before deleting `ft05.txn`.

```powershell
'db.getSiblingDB("ft").getCollectionNames().filter(n => n.startsWith("ft01")).forEach(n => db.getSiblingDB("ft")[n].drop())' | docker exec -i mongo mongosh --quiet
```

Cases 3, 4 and 5 commit Kafka offsets for their consumer group; delete the group too so the job starts from the beginning:

```powershell
docker exec broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --delete --group ft03
```
