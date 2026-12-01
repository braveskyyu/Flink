<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 01-02 Message key for ordering + deduplication by version

[⬆ Examples home](../../README.md) | [01. Kafka to MongoDB](../README.md)

The problem with [01-01](../01-basic-pipeline/README.md): nothing decides which message is newer; **whatever Flink processes last simply overwrites MongoDB**. The messages also have no key, so messages of one account are spread over different partitions with no guaranteed order. A duplicate or late old message can overwrite newer data.

This case shows two layers of protection:

1. **Kafka message key = account number**: all messages of one account go to the same partition, and order within a partition is strict.
2. **Flink SQL deduplicates by `version`**: only the highest version per account is kept, so old or duplicate messages no longer overwrite newer data.

```
                                                                ┌─► no dedup ───────────► bank.loan_account_naive (control group)
Kafka: loan-account-v2 (key = account number) ─► Flink SQL job ─┤
                                                                └─► dedup by version ───► bank.loan_account_v2
```

One job writes two collections side by side: `loan_account_naive` without deduplication (the control group) and `loan_account_v2` with it. Each line of the data files is `key|value`: the message key (account number) before `|`, the JSON after it.

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job with message keys and deduplication; **focus on (1) and (4)** |
| [data/01-in-order.txt](data/01-in-order.txt) | Batch 1: changes in their normal order. LN0001 goes version 1 → 2 → 3 |
| [data/02-late-and-duplicate.txt](data/02-late-and-duplicate.txt) | Batch 2: a duplicate LN0001 v2, a late LN0001 v1, a late LN0003 v1 |
| [data/03-no-order.txt](data/03-no-order.txt) | Extra batch for further testing: LN0002 versions 3, 1, 2, sent in that (wrong) order |

The environment must be running; see [Installation](../../README.md#installation).

## What the SQL adds compared with 01-01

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

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

**1. Send batch 1 (with keys)**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account-v2 -P -K '|' -l "/examples/01. Kafka to MongoDB/02-key-ordering-and-dedup/data/01-in-order.txt"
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
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/01. Kafka to MongoDB/02-key-ordering-and-dedup/job.sql"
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
docker exec kcat kcat -b broker:9092 -t loan-account-v2 -P -K '|' -l "/examples/01. Kafka to MongoDB/02-key-ordering-and-dedup/data/02-late-and-duplicate.txt"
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

## Summary

| | Solves | Does not solve |
|---|---|---|
| Message key = account number | One account is ordered **inside Kafka** | Upstream re-sending or replaying old messages (batch 2 is exactly that; a correct key does not help) |
| Flink dedup by version | Duplicate and late old messages cannot overwrite newer data | Requires a **reliable version** in the message |
