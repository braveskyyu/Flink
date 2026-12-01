<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 04. Aggregations

[⬆ Examples home](../README.md)

Stateful aggregations on event streams with Flink SQL: running counts, min / max, three kinds of time windows, OVER aggregations, Top-N rankings, state TTL, and watermarks with late data. All 10 cases use banking-style sample data.

```
sample data ─(kcat)─► Kafka topic ─► Flink SQL job ─► MongoDB (database agg)
```

## The 10 cases

| # | Folder | Topic | Banking scenario | Key SQL |
|---|---|---|---|---|
| 1 | [01-count-by-key](01-count-by-key/README.md) | Count events by key | Transaction count and total per account | `GROUP BY` + `COUNT(*)` |
| 2 | [02-min-max-by-key](02-min-max-by-key/README.md) | Min or max value by key | Smallest and largest transaction per account | `MIN` / `MAX` |
| 3 | [03-tumbling-windows](03-tumbling-windows/README.md) | Tumbling windows | Hourly volume per channel | `TUMBLE` |
| 4 | [04-hopping-windows](04-hopping-windows/README.md) | Hopping windows | Card spend over the last hour, every 30 minutes | `HOP` |
| 5 | [05-cumulating-windows](05-cumulating-windows/README.md) | Cumulating windows | Daily card spend so far, every hour, against a daily limit | `CUMULATE` |
| 6 | [06-over-aggregations](06-over-aggregations/README.md) | OVER aggregations | Velocity check: transactions in the hour before each one | `OVER (... RANGE BETWEEN ...)` |
| 7 | [07-top-n](07-top-n/README.md) | Top-N | Top 3 merchants by total spend | `ROW_NUMBER() ... <= 3` |
| 8 | [08-top-n-per-window](08-top-n-per-window/README.md) | Top-N per window | Top 2 merchants in each hour | `TUMBLE` + `ROW_NUMBER` |
| 9 | [09-state-ttl](09-state-ttl/README.md) | State TTL | Forget accounts with no transaction for a while, and what that costs | `STATE_TTL` hint / `table.exec.state.ttl` |
| 10 | [10-watermark-late-data](10-watermark-late-data/README.md) | Watermarks and late data | Hourly volume per channel with out-of-order and late transactions | `WATERMARK`, `CURRENT_WATERMARK`, `table.exec.source.idle-timeout` |

## Prerequisites

The environment must be running; see [Installation](../README.md#installation) on the examples home page. All commands are run in **Windows PowerShell** (not cmd), from the **examples folder** (the one that contains `docker-compose.yml`).

## Two kinds of results

| | Updating results (1, 2, 7, 9) | Window results (3, 4, 5, 8, 10) |
|---|---|---|
| When rows are emitted | Every time an input row changes the result | Once per window, when the watermark passes the window end |
| Can a result change later? | Yes, it is updated in place | No, it is final |
| State | Kept for every key, forever (use a [state TTL](09-state-ttl/README.md) in production) | Dropped when the window closes |
| Needs event time? | No | Yes |

Because results change or arrive per key and window, every sink has a primary key and writes in upsert mode.

## Output: MongoDB database `agg`

| Case | Collection | Primary key (= document `_id`) |
|---|---|---|
| 01 | `ag01_txn_count` | `acct_no` |
| 02 | `ag02_txn_min_max` | `acct_no` |
| 03 | `ag03_hourly_volume` | `(channel, window_start)` |
| 04 | `ag04_rolling_spend` | `(card_no, window_start)` |
| 05 | `ag05_daily_spend` | `(card_no, window_start, window_end)` |
| 06 | `ag06_txn_velocity` | `txn_id` |
| 07 | `ag07_top_merchants` | `merchant_rank` |
| 08 | `ag08_hourly_top_merchants` | `(window_start, merchant_rank)` |
| 09 | `ag09_txn_count`, `ag09_txn_count_ttl` | `acct_no` |
| 10 | `ag10_hourly_volume`, `ag10_late_txn` | `(channel, window_start)`, `txn_id` |

Window times are `TIMESTAMP(3)` and appear in MongoDB as `ISODate('...Z')`; the value is the local time unchanged.

## Every case follows the same 4 steps

**(1) Send sample data to Kafka** (kcat reads the file from `/examples`):

```powershell
docker exec kcat kcat -b broker:9092 -t ag01.txn -P -l "/examples/04. Aggregations/01-count-by-key/data/txn.txt"
```

**(2) Submit the Flink SQL job**:

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Aggregations/01-count-by-key/job.sql"
```

**(3) Check the result** with the command in the case README, or in Compass.

**(4) Stop the job** in the Flink UI (<http://localhost:8081>) → **Cancel Job**.

> ⚠️ The Flink cluster has **3 slots**; each running job uses one. Cancel jobs that are no longer needed.

## Cases that use event time (3, 4, 5, 6, 8) need a 1-partition input topic

The case README includes the command. (Case 10 uses 2 partitions on purpose, to show what an empty partition does to the watermark.) Each data file also ends with one later "tick" event whose only purpose is to move the watermark forward, so the earlier windows close (cases 3, 4, 5, 8) or the earlier events get processed (case 6). The tick event itself is never processed, because no later event moves the watermark past it.

## Running a case again (clean slate)

Stop the job, then delete the case's topics and collections (replace `ag03` with the case number):

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | Select-String '^ag03\.' | ForEach-Object { docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $_.Line --if-exists }
```

```powershell
'db.getSiblingDB("agg").getCollectionNames().filter(n => n.startsWith("ag03")).forEach(n => db.getSiblingDB("agg")[n].drop())' | docker exec -i mongo mongosh --quiet
```
