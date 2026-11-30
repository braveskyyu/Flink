<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# Example 01: Kafka → MongoDB

[⬆ Examples home](../README.md)

The starting point for all the other examples, in two parts:

- **Part 1 – the basic pipeline**: Flink reads JSON messages from a Kafka topic → filters / transforms them → upserts them into MongoDB.
- **Part 2 – message key for ordering + deduplication by version**: what goes wrong in part 1 when messages arrive late or twice, and two layers of protection against it.

```
Part 1:  kcat (simulated upstream system) ──► Kafka: loan-account ──► Flink SQL job ──► MongoDB: bank.loan_account

                                                                      ┌─► no dedup ───────────► bank.loan_account_naive (control group)
Part 2:  Kafka: loan-account-v2 (key = account number) ─► Flink ──────┤
                                                                      └─► dedup by version ───► bank.loan_account_v2
```

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | Part 1: the Flink SQL job; **start here**, every step is commented |
| [data/loan-account.jsonl](data/loan-account.jsonl) | Part 1: 5 test messages: 3 valid, 1 with status `TEST` (filtered out), 1 that is not JSON (skipped) |
| [data/loan-account-update.jsonl](data/loan-account-update.jsonl) | Part 1: one update for LN0001, used to show the upsert |
| [job-dedup.sql](job-dedup.sql) | Part 2: the Flink SQL job with message keys and deduplication; **focus on (1) and (4)** |
| [data/01-in-order.txt](data/01-in-order.txt) | Part 2, batch 1: changes in their normal order. LN0001 goes version 1 → 2 → 3 |
| [data/02-late-and-duplicate.txt](data/02-late-and-duplicate.txt) | Part 2, batch 2: a duplicate LN0001 v2, a late LN0001 v1, a late LN0003 v1 |
| [data/03-no-order.txt](data/03-no-order.txt) | Part 2, extra batch for your own test: LN0002 versions 3, 1, 2, sent in that (wrong) order |

The environment must be running; see [Installation](../README.md#installation). All commands are PowerShell, run from the examples folder.

---

## Part 1: the basic pipeline

No CDC yet; the messages are plain JSON.

### job.sql does only 3 things

1. **CREATE TABLE (Kafka source)**: tells Flink which topic to read, that messages are JSON, and which fields they have. Creating the table reads no data.
2. **CREATE TABLE (MongoDB sink)**: tells Flink which database and collection to write to.
   With `PRIMARY KEY (acct_no)` the sink runs in **upsert mode**: the `acct_no` value becomes the MongoDB `_id`, and a newer message for the same account **overwrites** the old document instead of adding another one.
3. **INSERT INTO … SELECT …**: the actual job. Once submitted it **keeps running** on the Flink cluster and processes each Kafka message as it arrives.

The core idea of Flink SQL: **treat both the Kafka topic and the MongoDB collection as "tables"; the job is one `INSERT INTO target SELECT … FROM source`.**

### Run

**1. Send the test messages to Kafka**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account -P -l "/examples/01-kafka-to-mongodb/data/loan-account.jsonl"
```

You can see the messages in **Kafka UI**: <http://localhost:8080> → Topics → `loan-account` → Messages.

**2. Submit the Flink SQL job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f /examples/01-kafka-to-mongodb/job.sql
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
docker exec kcat kcat -b broker:9092 -t loan-account -P -l "/examples/01-kafka-to-mongodb/data/loan-account-update.jsonl"
```

```powershell
'print("count=" + db.getSiblingDB("bank").loan_account.countDocuments()); printjson(db.getSiblingDB("bank").loan_account.findOne({_id:"LN0001"}))' | docker exec -i mongo mongosh --quiet
```

Expected: still **3** documents; LN0001's `outstanding_bal` is now 415000.00 and `repaid_amt` is 85000.00.

**5. Stop the job**

In the Flink Web UI, open the job → **Cancel Job** (top right).
(Until it is stopped, the job keeps running and waiting for new messages; that is normal for stream processing.)

---

## Part 2: message key for ordering + deduplication by version

The problem with part 1: nothing decides which message is newer; **whatever Flink processes last simply overwrites MongoDB**. The messages also have no key, so messages of one account are spread over different partitions with no guaranteed order. A duplicate or late old message can overwrite newer data.

Part 2 shows two layers of protection:

1. **Kafka message key = account number**: all messages of one account go to the same partition, and order within a partition is strict.
2. **Flink SQL deduplicates by `version`**: only the highest version per account is kept, so old or duplicate messages no longer overwrite newer data.

One job writes two collections side by side: `loan_account_naive` without deduplication (the control group) and `loan_account_v2` with it. Each line of the data files is `key|value`: the message key (account number) before `|`, the JSON after it.

### What the SQL adds compared with part 1

**(1) Read the message key**

```sql
'key.format'           = 'raw',
'key.fields'           = 'msg_key',
'value.format'         = 'json',
'value.fields-include' = 'EXCEPT_KEY',
```

`METADATA FROM 'partition'` / `'offset'` also read each message's partition and offset, to make them visible.

**(4) Deduplicate: ROW_NUMBER + rn = 1**

```sql
SELECT ... FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY acct_no ORDER BY version DESC) AS rn
  FROM loan_account_kafka_v2
)
WHERE rn = 1;
```

- `PARTITION BY acct_no`: group by account
- `ORDER BY version DESC`: within a group, rank by version from highest to lowest
- `rn = 1`: per account, keep only the highest version

Flink keeps the current highest version per account in **state**:
- a higher version arrives → the top row changes → a new result is emitted → MongoDB is updated
- a lower or equal version arrives → the top row is unchanged → **nothing is emitted** → MongoDB is untouched

This state is saved with each checkpoint and survives a job restart.

**`EXECUTE STATEMENT SET BEGIN ... END;`** combines the two INSERTs into one job that shares one Kafka source.

### Run

**1. Send batch 1 (with keys)**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account-v2 -P -K '|' -l "/examples/01-kafka-to-mongodb/data/01-in-order.txt"
```

`-K '|'` means that on each line the part before `|` is the key and the rest is the value.

**2. See which partition each message went to**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account-v2 -C -e -f 'key=%k partition=%p offset=%o\n'
```

Result:

```
key=LN0002 partition=0 offset=0
key=LN0003 partition=1 offset=0
key=LN0003 partition=1 offset=1
key=LN0001 partition=2 offset=0
key=LN0001 partition=2 offset=1
key=LN0001 partition=2 offset=2
```

**The same key always lands in the same partition**, and the offset is the order. Kafka UI (<http://localhost:8080>) shows the same in the Key and Partition columns of the Messages page.

**3. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f /examples/01-kafka-to-mongodb/job-dedup.sql
```

**4. Compare the two collections**

```powershell
'const d=db.getSiblingDB("bank"); ["loan_account_naive","loan_account_v2"].forEach(n=>{print("--- "+n+" ---"); d[n].find().sort({_id:1}).forEach(x=>print(x._id+"  balance="+x.outstanding_bal+"  version="+x.version))})' | docker exec -i mongo mongosh --quiet
```

Result: batch 1 arrived in normal order, so both collections are **the same**, with the newest versions.

```
--- loan_account_naive ---
LN0001  balance=410000.00  version=3
LN0002  balance=30000.00  version=1
LN0003  balance=0.00  version=2
--- loan_account_v2 ---
LN0001  balance=410000.00  version=3
LN0002  balance=30000.00  version=1
LN0003  balance=0.00  version=2
```

**5. Send batch 2: duplicates + late old messages**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account-v2 -P -K '|' -l "/examples/01-kafka-to-mongodb/data/02-late-and-duplicate.txt"
```

Run the query from step 4 again:

```
--- loan_account_naive ---
LN0001  balance=420000.00  version=1     ← overwritten by the late v1, data went backwards ❌
LN0002  balance=30000.00  version=1
LN0003  balance=5000.00  version=1       ← a settled loan "came back to life" ❌
--- loan_account_v2 ---
LN0001  balance=410000.00  version=3     ← stays newest ✅
LN0002  balance=30000.00  version=1
LN0003  balance=0.00  version=2          ← stays newest ✅
```

**6. Stop the job**: Flink UI (<http://localhost:8081>) → `example-01-key-ordering-and-dedup` → Cancel Job.

### Summary

| | Solves | Does not solve |
|---|---|---|
| Message key = account number | One account is ordered **inside Kafka** | Upstream re-sending or replaying old messages (batch 2 is exactly that; a correct key does not help) |
| Flink dedup by version | Duplicate and late old messages cannot overwrite newer data | Requires a **reliable version** in the message |
