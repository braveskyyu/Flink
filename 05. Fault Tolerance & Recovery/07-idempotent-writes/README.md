<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-07 Idempotent writes

[⬆ Examples home](../../README.md) | [05. Fault Tolerance & Recovery](../README.md)

**Scenario**: a job copies transactions from Kafka to MongoDB. After a TaskManager crash, Flink processes the transactions since the last checkpoint **again** and writes them to MongoDB a second time. Whether that creates duplicates depends only on the **key** of the target collection. The job writes the same transactions to three collections with different keys, for comparison.

```
                 ┌─► ft07_txn_append     no primary key          → duplicates after a crash
ft07.txn ─► Flink┼─► ft07_txn_upsert     key = txn_id            → no duplicates (idempotent)
                 └─► ft07_txn_uuid_key   key = UUID() per row    → duplicates, despite the key
```

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job: one source, three MongoDB sinks with different keys |
| [data/txn-1.txt](data/txn-1.txt) | Batch 1: I01 to I05 |
| [data/txn-2.txt](data/txn-2.txt) | Batch 2: I06 to I08, sent just before the crash |

## What idempotent means

A write is **idempotent** if doing it twice has the same result as doing it once.

The MongoDB sink is **at-least-once**: after a failure, the job goes back to the latest checkpoint and writes the rows since then again ([05-01](../01-checkpoint-auto-restart/README.md)). The connector does not support exactly-once, so a correct result depends on the second write doing no harm:

| Sink | What a write does | Same row written twice |
|---|---|---|
| No primary key | Inserts a new document; MongoDB generates a new `_id` | Two documents: a **duplicate** |
| Primary key from the data (`txn_id`) | Writes the document with `_id = txn_id`, replacing it if it exists (upsert) | The same document, overwritten with the same values: **idempotent** |
| Primary key generated while processing (`UUID()`) | Upsert, but with a key that is new every time the row is processed | Two documents with different `_id`s: a **duplicate** |

## Key SQL (full version in [job.sql](job.sql))

```sql
-- (1) No primary key
CREATE TABLE txn_append (txn_id STRING, acct_no STRING, amount DECIMAL(17, 2)) WITH (...);

-- (2) Primary key from the data
CREATE TABLE txn_upsert (
  txn_id STRING, acct_no STRING, amount DECIMAL(17, 2),
  PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (...);

-- (3) Primary key generated while processing
CREATE TABLE txn_uuid_key (
  id STRING, txn_id STRING, acct_no STRING, amount DECIMAL(17, 2),
  PRIMARY KEY (id) NOT ENFORCED
) WITH (...);

INSERT INTO txn_append   SELECT txn_id, acct_no, amount FROM txn;
INSERT INTO txn_upsert   SELECT txn_id, acct_no, amount FROM txn;
INSERT INTO txn_uuid_key SELECT UUID(), txn_id, acct_no, amount FROM txn;
```

`NOT ENFORCED` means that Flink does not check that the key is unique; it uses the key to decide which document to write.

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

> ⚠️ Step 5 stops the TaskManager, so **all** running jobs are stopped. Cancel other jobs first.

**1. Send batch 1 and submit the job**

```powershell
docker exec kcat kcat -b broker:9092 -t ft07.txn -P -l "/examples/05. Fault Tolerance & Recovery/07-idempotent-writes/data/txn-1.txt"
```

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/07-idempotent-writes/job.sql"
```

**2. Check the result**: number of documents, total amount, and the transaction IDs of each collection

```powershell
'const d=db.getSiblingDB("ft"); ["ft07_txn_append","ft07_txn_upsert","ft07_txn_uuid_key"].forEach(n => { const docs = d[n].find().toArray(); const ids = docs.map(x => x.txn_id).sort(); const total = docs.reduce((s, x) => s + parseFloat(x.amount.toString()), 0); print(n.padEnd(18) + "  " + String(docs.length).padStart(2) + " documents  total=" + total.toFixed(2) + "  " + ids.join(" ")) })' | docker exec -i mongo mongosh --quiet
```

```
ft07_txn_append      5 documents  total=17740.00  I01 I02 I03 I04 I05
ft07_txn_upsert      5 documents  total=17740.00  I01 I02 I03 I04 I05
ft07_txn_uuid_key    5 documents  total=17740.00  I01 I02 I03 I04 I05
```

**3. Wait for a checkpoint**: Flink UI (<http://localhost:8081>) → `ft07-idempotent-writes` → **Checkpoints** tab, until there is a completed checkpoint (at most 30 s).

**4. Right after the next checkpoint completes, send batch 2**, then run the query of step 2 again

```powershell
docker exec kcat kcat -b broker:9092 -t ft07.txn -P -l "/examples/05. Fault Tolerance & Recovery/07-idempotent-writes/data/txn-2.txt"
```

```
ft07_txn_append      8 documents  total=30300.00  I01 I02 I03 I04 I05 I06 I07 I08
ft07_txn_upsert      8 documents  total=30300.00  I01 I02 I03 I04 I05 I06 I07 I08
ft07_txn_uuid_key    8 documents  total=30300.00  I01 I02 I03 I04 I05 I06 I07 I08
```

I06 to I08 are in MongoDB, but the last completed checkpoint was taken **before** them.

**5. Crash the TaskManager**, quickly, before the next checkpoint

```powershell
docker compose kill taskmanager
```

**6. Start the TaskManager again**

```powershell
docker compose start taskmanager
```

Wait until the job is `RUNNING` again and a **new** checkpoint has completed: in the Checkpoints tab, *Overview* shows the checkpoint it restored from under **Latest Restore**, and **History** shows a newer completed checkpoint. In the test this took 1 to 2 minutes.

**7. Run the query of step 2 again**

```
ft07_txn_append     11 documents  total=42860.00  I01 I02 I03 I04 I05 I06 I06 I07 I07 I08 I08
ft07_txn_upsert      8 documents  total=30300.00  I01 I02 I03 I04 I05 I06 I07 I08
ft07_txn_uuid_key   11 documents  total=42860.00  I01 I02 I03 I04 I05 I06 I06 I07 I07 I08 I08
```

The job went back to the checkpoint before batch 2, read I06 to I08 from Kafka again and wrote them to all three collections again:

| Collection | Result | Why |
|---|---|---|
| `ft07_txn_append` | I06–I08 **twice**, total too high by 12,560.00 | Every write inserts a new document |
| `ft07_txn_upsert` | Every transaction **once**, total correct | The second write overwrote the same document with the same values |
| `ft07_txn_uuid_key` | I06–I08 **twice**, total too high by 12,560.00 | The replayed rows got new UUIDs, so new documents |

**8. Look at one replayed transaction in each collection**

```powershell
'const d=db.getSiblingDB("ft"); ["ft07_txn_append","ft07_txn_upsert","ft07_txn_uuid_key"].forEach(n => { print("--- " + n); d[n].find({txn_id: "I07"}).forEach(x => print("_id=" + x._id + "  txn_id=" + x.txn_id + "  amount=" + x.amount)) })' | docker exec -i mongo mongosh --quiet
```

```
--- ft07_txn_append
_id=6b0f82d6b648740a0cdd32e6  txn_id=I07  amount=60.00
_id=6b0f83434ebe7e4ffaa3e99b  txn_id=I07  amount=60.00
--- ft07_txn_upsert
_id=I07  txn_id=I07  amount=60.00
--- ft07_txn_uuid_key
_id=f764c072-c2da-43a9-9d7d-c9e854e3bfee  txn_id=I07  amount=60.00
_id=18eda933-ec56-48ec-8598-2bc70a7fceab  txn_id=I07  amount=60.00
```

**9. Stop the job**: Flink UI → `ft07-idempotent-writes` → Cancel Job

## Choosing the key

The key must identify **the business record**, and it must be **the same every time the record is processed**:

| Key | Idempotent? |
|---|---|
| An ID from the source data: transaction ID, account number, `(account, date)` | Yes |
| For aggregations: the `GROUP BY` columns, e.g. `acct_no` ([05-01](../01-checkpoint-auto-restart/README.md)) or `(channel, window_start)` ([04-03](../../04.%20Aggregations/03-tumbling-windows/README.md)) | Yes: the sink's primary key is the `GROUP BY` columns |
| `UUID()`, `RAND()`, `PROCTIME()`, `NOW()`, `CURRENT_TIMESTAMP` | No: a different value when the row is processed again |
| No key | No |

Idempotent writes only prevent duplicates; they do not keep **older** data from overwriting newer data. If the same key can arrive in the wrong order, see [01-02](../../01.%20Kafka%20to%20MongoDB/02-key-ordering-and-dedup/README.md). For Kafka as the target, where records cannot be overwritten, see [05-06](../06-end-to-end-exactly-once/README.md).
