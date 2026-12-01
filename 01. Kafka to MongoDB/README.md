<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 01. Kafka to MongoDB

[⬆ Examples home](../README.md)

The starting point for all the other examples: a Flink SQL job that reads JSON messages from Kafka and upserts them into MongoDB, then what goes wrong when messages arrive late or twice, and how to protect against it, and finally how to apply database changes (insert, update, delete) captured by a CDC tool.

```
sample data ─(kcat)─► Kafka topic ─► Flink SQL job ─► MongoDB (database bank)
```

## The 3 cases

| # | Folder | Topic | What you learn |
|---|---|---|---|
| 1 | [01-basic-pipeline](01-basic-pipeline/README.md) | The basic pipeline | Kafka source table, MongoDB sink table, `INSERT INTO … SELECT`, upsert by primary key |
| 2 | [02-key-ordering-and-dedup](02-key-ordering-and-dedup/README.md) | Ordering and deduplication | Message keys and partitions, ordering per key, keeping only the newest version with `ROW_NUMBER() … WHERE rn = 1` |
| 3 | [03-cdc-debezium-json](03-cdc-debezium-json/README.md) | CDC | Applying Debezium change events (insert, update, delete) to MongoDB with `debezium-json`; aggregations on a changelog |

**Suggested order**: 1 → 2 → 3.

## Before you start

The environment must be running; see [Installation](../README.md#installation) on the examples home page. All commands are run in **Windows PowerShell** (not cmd), from the **examples folder** (the one that contains `docker-compose.yml`).

## Output: MongoDB database `bank`

| Case | Topic | Collection | Primary key (= document `_id`) |
|---|---|---|---|
| 01 | `loan-account` | `loan_account` | `acct_no` |
| 02 | `loan-account-v2` | `loan_account_naive`, `loan_account_v2` | `acct_no` |
| 03 | `lnsdb.LNS.LOAN_ACCOUNT` | `loan_account_cdc`, `loan_type_summary_cdc` | `acct_no` / `loan_type` |

You can browse the results in **MongoDB Compass**: connect to `mongodb://localhost:27017` → database `bank`.

## Running a case again (clean slate)

Jobs read their topics from the earliest offset (`earliest-offset`). To start over, stop the job, then delete the case's topic and collections. For case 01:

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic loan-account --if-exists
```

```powershell
'db.getSiblingDB("bank").loan_account.drop()' | docker exec -i mongo mongosh --quiet
```

For case 02:

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic loan-account-v2 --if-exists
```

```powershell
'["loan_account_naive","loan_account_v2"].forEach(n => db.getSiblingDB("bank")[n].drop())' | docker exec -i mongo mongosh --quiet
```

For case 03:

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic lnsdb.LNS.LOAN_ACCOUNT --if-exists
```

```powershell
'["loan_account_cdc","loan_type_summary_cdc"].forEach(n => db.getSiblingDB("bank")[n].drop())' | docker exec -i mongo mongosh --quiet
```
