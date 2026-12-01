<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 02. Routing & Filtering

[⬆ Examples home](../README.md)

Event routing and filtering with Flink SQL: split, merge, interval join, filter, deduplicate, deduplicate per window and pattern matching. All 7 cases use banking-style sample data.

```
sample data ─(kcat)─► Kafka topic ─► Flink SQL job ─► MongoDB (database rf)
```

Versions: Flink 1.20.2, Kafka 4.0.0, MongoDB 8.0, flink-sql-connector-mongodb 2.0.0-1.20.0.

## The 7 cases

| # | Folder | Topic | Banking scenario | Key SQL |
|---|---|---|---|---|
| 1 | [01-split-stream](01-split-stream/README.md) | Split one stream into several | Route transactions by channel into separate collections | `EXECUTE STATEMENT SET` + several `WHERE` |
| 2 | [02-merge-streams](02-merge-streams/README.md) | Merge several streams into one | Unify transactions from the deposit, time-deposit and loan systems | `UNION ALL` |
| 3 | [03-interval-join](03-interval-join/README.md) | Join two streams within a time range | Was a disbursement request confirmed within 30 minutes? | `JOIN ... BETWEEN ... AND ... + INTERVAL` |
| 4 | [04-filter](04-filter/README.md) | Filter | Pick out large transactions that need a manual review | `WHERE` / `IN` / `LIKE` / `COALESCE` |
| 5 | [05-deduplicate](05-deduplicate/README.md) | Remove duplicate events | The same payment was sent several times | `ROW_NUMBER() ... WHERE rn = 1` |
| 6 | [06-deduplicate-per-window](06-deduplicate-per-window/README.md) | Deduplicate within each time window | At most one low-balance alert per account per hour | `TUMBLE` + `ROW_NUMBER` |
| 7 | [07-match-recognize](07-match-recognize/README.md) | Find a pattern in an event stream | Card testing: a tiny charge followed by a large one | `MATCH_RECOGNIZE` |

**Suggested order**: 4 → 1 → 2 → 5 → 3 → 6 → 7.
Cases 4, 1 and 2 are the simplest and do not involve time; from case 5 onwards they use time attributes and watermarks, and get gradually harder.

## Prerequisites

The cases run on a local Docker environment with these containers on one Docker network:

| Container | Used for |
|---|---|
| `broker` | Kafka broker (`broker:9092`) |
| `kcat` | Command-line tool to send and read Kafka messages |
| `jobmanager`, `taskmanager`, `sql-client` | Flink 1.20 cluster and SQL client (the Kafka and MongoDB SQL connectors are in the image) |
| `mongo` | MongoDB 8.0 (`mongo:27017`, exposed to the host on `localhost:27017`) |
| `kafka-ui` (optional) | Kafka web UI at <http://localhost:8080> |

To install and start this environment, see [Installation](../README.md#installation) on the examples home page. All commands below are run in **Windows PowerShell** (not cmd), from the **examples folder** (the one that contains `docker-compose.yml`).

The Kafka and MongoDB SQL connectors are built into the Flink image, so the jobs need no extra jars.

## All output goes to the MongoDB database `rf`

| Case | Collection | Primary key (= document `_id`) |
|---|---|---|
| 01 | `rf01_txn_atm` / `rf01_txn_online` / `rf01_txn_other` | `txn_id` |
| 02 | `rf02_txn_unified` | `(source_system, account_no, event_time)` |
| 03 | `rf03_disb_matched` | `request_id` |
| 04 | `rf04_txn_review` | `txn_id` |
| 05 | `rf05_payment_dedup` | `txn_id` |
| 06 | `rf06_low_balance_notify` | `(acct_no, window_start)` |
| 07 | `rf07_card_testing_alert` | `(card_no, large_txn_id)` |

- Every sink defines a primary key, so it works in **upsert** mode: one document per key, and processing the same row again does not create a duplicate.
- With a single-field key, `_id` is that field's value; with several fields, `_id` is a nested document, e.g. `_id: { acct_no: 'A1001', window_start: ... }`.
- You can browse the results in **MongoDB Compass**: connect to `mongodb://localhost:27017` → database `rf`. In the Documents tab, click refresh or **Find** to re-run the query.
- `TIMESTAMP(3)` columns are stored as `ISODate('...Z')`. The value is unchanged (10:04 stays 10:04); the type has no time zone, so it is stored as if it were UTC.

## Every case follows the same 4 steps

Each case README has the complete commands; this is what they do.

**(1) Send sample data to Kafka**: kcat reads the data file from `/examples` (the examples folder is mounted there) and sends it line by line.

```powershell
docker exec kcat kcat -b broker:9092 -t rf04.txn -P -l "/examples/02. Routing & Filtering/04-filter/data/txn.txt"
```

**(2) Submit the Flink SQL job**: start a temporary SQL client container and run one case's `job.sql` from `/examples`.

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/02. Routing & Filtering/04-filter/job.sql"
```

**(3) Check the result**: in Compass, or with mongosh:

```powershell
'db.getSiblingDB("rf").rf04_txn_review.find().forEach(x => printjson(x))' | docker exec -i mongo mongosh --quiet
```

Input data can also be viewed in Kafka UI (<http://localhost:8080>).

**(4) Stop the job**: in the Flink UI (<http://localhost:8081>), open the job and click **Cancel Job**.

> ⚠️ **Always stop jobs you no longer need.** The local Flink cluster has **3 slots**, each job uses 1, so at most 3 jobs can run at once. When the slots are full, a new job stays in CREATED / SCHEDULED.

## Cases that use event time (3, 5, 6, 7) need a 1-partition input topic

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic rf06.low-balance --partitions 1
```

Why: auto-created topics have 3 partitions. With only a few sample messages, some partitions may stay empty. Flink's watermark (event-time progress) is the **minimum across all partitions**, so an empty partition holds the watermark back, and windows and pattern matches never emit.

In production this is usually handled with an idle timeout instead, for example `SET 'table.exec.source.idle-timeout' = '10s';`, so partitions without data stop holding the watermark back. A single partition keeps these examples simple and their results stable.

## Running a case again (clean slate)

Jobs read their topics from the earliest offset (`earliest-offset`). To start over, stop the job, then delete the case's topics and collections (replace `rf04` with the case number):

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | Select-String '^rf04\.' | ForEach-Object { docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $_.Line --if-exists }
```

```powershell
'db.getSiblingDB("rf").getCollectionNames().filter(n => n.startsWith("rf04")).forEach(n => db.getSiblingDB("rf")[n].drop())' | docker exec -i mongo mongosh --quiet
```

## Output to MongoDB or to Kafka?

These cases all write to MongoDB, so results can be looked up by `_id` in Compass. In real projects both are common:

| | Write to a Kafka topic | Write to MongoDB |
|---|---|---|
| Stores | "What happened" (events, every one, in order) | "What it is now" (state, overwritten by primary key) |
| Used by | Several downstream consumers, each subscribing on its own; can feed another Flink job | An application querying by key, e.g. a mobile banking app looking up an account |
| Replay | Yes, re-read from any offset | No, only the latest value |

A common setup: an operational store such as MongoDB is the end of the main pipeline, while split or filtered intermediate results that other systems need are written back to Kafka.
