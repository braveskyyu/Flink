<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 01-01 Basic pipeline: Kafka → MongoDB

[⬆ Examples home](../../README.md) | [01. Kafka to MongoDB](../README.md)

The starting point for all the other examples: Flink reads JSON messages from a Kafka topic → filters / transforms them → upserts them into MongoDB. No CDC yet; the messages are plain JSON.

```
kcat (simulated upstream system) ──► Kafka: loan-account ──► Flink SQL job ──► MongoDB: bank.loan_account
```

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job; **start here**, every step is commented |
| [data/loan-account.txt](data/loan-account.txt) | 5 test messages: 3 valid, 1 with status `TEST` (filtered out), 1 that is not JSON (skipped) |
| [data/loan-account-update.txt](data/loan-account-update.txt) | One update for LN0001, used to show the upsert |

The environment must be running; see [Installation](../../README.md#installation). All commands are PowerShell, run from the examples folder.

## job.sql does only 3 things

1. **CREATE TABLE (Kafka source)**: tells Flink which topic to read, that messages are JSON, and which fields they have. Creating the table reads no data.
2. **CREATE TABLE (MongoDB sink)**: tells Flink which database and collection to write to.
   With `PRIMARY KEY (acct_no)` the sink runs in **upsert mode**: the `acct_no` value becomes the MongoDB `_id`, and a newer message for the same account **overwrites** the old document instead of adding another one.
3. **INSERT INTO … SELECT …**: the actual job. Once submitted it **keeps running** on the Flink cluster and processes each Kafka message as it arrives.

The core idea of Flink SQL: **treat both the Kafka topic and the MongoDB collection as "tables"; the job is one `INSERT INTO target SELECT … FROM source`.**

## Run

**1. Send the test messages to Kafka**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account -P -l "/examples/01. Kafka to MongoDB/01-basic-pipeline/data/loan-account.txt"
```

You can see the messages in **Kafka UI**: <http://localhost:8080> → Topics → `loan-account` → Messages.

**2. Submit the Flink SQL job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/01. Kafka to MongoDB/01-basic-pipeline/job.sql"
```

Success looks like `SQL update statement has been successfully submitted to the cluster` followed by a Job ID.
In the Flink Web UI <http://localhost:8081>, the job `example-01-kafka-to-mongodb` is RUNNING.

**3. Check the result in MongoDB**

```powershell
'db.getSiblingDB("bank").loan_account.find().forEach(d => printjson(d))' | docker exec -i mongo mongosh --quiet
```

Expected: 3 documents (LN0001, LN0002, LN0003). `loan_type` is upper-cased, there is a calculated field `repaid_amt`, and amounts are `Decimal128`.
The `TEST` message was removed by WHERE; the `this is not json` line was skipped because of `json.ignore-parse-errors`.

**4. Show the upsert: send an update for LN0001**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account -P -l "/examples/01. Kafka to MongoDB/01-basic-pipeline/data/loan-account-update.txt"
```

```powershell
'print("count=" + db.getSiblingDB("bank").loan_account.countDocuments()); printjson(db.getSiblingDB("bank").loan_account.findOne({_id:"LN0001"}))' | docker exec -i mongo mongosh --quiet
```

Expected: still **3** documents; LN0001's `outstanding_bal` is now 415000.00 and `repaid_amt` is 85000.00.

**5. Stop the job**

In the Flink Web UI, open the job → **Cancel Job** (top right).
(Until it is stopped, the job keeps running and waiting for new messages; that is normal for stream processing.)

## What's next

Nothing in this job decides which message is newer: whatever Flink processes last overwrites MongoDB. [01-02 Key ordering and deduplication](../02-key-ordering-and-dedup/README.md) shows what goes wrong when messages arrive late or twice, and how to protect against it.
