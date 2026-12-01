<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 03. Manipulating & Enriching Streams

[⬆ Examples home](../README.md)

Deriving transformed and enriched streams with Flink SQL: sorting, timestamp conversion, looking at the previous event of a key, maps, arrays and user-defined functions. All 6 cases use banking-style sample data.

```
sample data ─(kcat)─► Kafka topic ─► Flink SQL job ─► MongoDB (database me)
```

## The 6 cases

| # | Folder | Topic | Banking scenario | Key SQL |
|---|---|---|---|---|
| 1 | [01-sort-events](01-sort-events/README.md) | Sort events | Put out-of-order transactions back into event-time order | `ORDER BY event_time` |
| 2 | [02-handle-timestamps](02-handle-timestamps/README.md) | Handle timestamps | Convert epoch milliseconds and AS400 `CYYMMDD` dates | `TO_TIMESTAMP_LTZ`, `TO_TIMESTAMP`, `CONVERT_TZ`, `DATE_FORMAT` |
| 3 | [03-fetch-prior-events](03-fetch-prior-events/README.md) | Fetch prior events by key | Compare each balance update with the previous one | `LAG(...) OVER (PARTITION BY ... ORDER BY ...)` |
| 4 | [04-handle-maps](04-handle-maps/README.md) | Handle maps | Card transactions with free-form attributes | `MAP<STRING, STRING>`, `attrs['key']`, `MAP_KEYS` |
| 5 | [05-expand-arrays](05-expand-arrays/README.md) | Expand arrays into rows | One document per loan tranche | `CROSS JOIN UNNEST` |
| 6 | [06-udf](06-udf/README.md) | User-defined function | Mask account and mobile numbers with a Java UDF | `ADD JAR`, `CREATE TEMPORARY FUNCTION` |

**Suggested order**: 4 → 5 → 2 → 3 → 1 → 6.
Cases 4, 5 and 2 do not wait for time to pass; 3 and 1 use watermarks; 6 adds a small Java build step.

## Before you start

The environment must be running; see [Installation](../README.md#installation) on the examples home page. All commands are run in **Windows PowerShell** (not cmd), from the **examples folder** (the one that contains `docker-compose.yml`).

## Output

| Case | Output | Primary key (= document `_id`) |
|---|---|---|
| 01 | Kafka topic `me01.txn-sorted` (a sorted stream; a collection has no order) | — |
| 02 | MongoDB `me.me02_txn_times` | `txn_id` |
| 03 | MongoDB `me.me03_balance_change` | `update_id` |
| 04 | MongoDB `me.me04_txn_flat` | `txn_id` |
| 05 | MongoDB `me.me05_tranche` | `(loan_no, tranche_no)` |
| 06 | MongoDB `me.me06_customer_masked` | `customer_id` |

Browse the MongoDB results in Compass (`mongodb://localhost:27017` → database `me`) or with the `mongosh` commands in each case README.

## Every case follows the same 4 steps

**(1) Send sample data to Kafka**: kcat reads the data file from `/examples` (the examples folder is mounted there).

```powershell
docker exec kcat kcat -b broker:9092 -t me04.txn -P -l "/examples/03. Manipulating & Enriching/04-handle-maps/data/txn.txt"
```

**(2) Submit the Flink SQL job**:

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Manipulating & Enriching/04-handle-maps/job.sql"
```

**(3) Check the result** with the command in the case README, or in Compass.

**(4) Stop the job**: in the Flink UI (<http://localhost:8081>), open the job and click **Cancel Job**.

> ⚠️ The Flink cluster has **3 slots**; each running job uses one. Cancel jobs you no longer need.

## Cases that use event time (1, 3) need a 1-partition input topic

The case README includes the command, for example:

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic me03.balance --partitions 1
```

With only a few sample messages, some of the 3 default partitions would stay empty, and an empty partition holds the watermark back (see [02. Routing & Filtering](../02.%20Routing%20%26%20Filtering/README.md#cases-that-use-event-time-3-5-6-7-need-a-1-partition-input-topic) for details).

## Running a case again (clean slate)

Stop the job, then delete the case's topics and collections (replace `me04` with the case number):

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | Select-String '^me04\.' | ForEach-Object { docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $_.Line --if-exists }
```

```powershell
'db.getSiblingDB("me").getCollectionNames().filter(n => n.startsWith("me04")).forEach(n => db.getSiblingDB("me")[n].drop())' | docker exec -i mongo mongosh --quiet
```
