<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 01-03 CDC with debezium-json

[⬆ Examples home](../../README.md) | [01. Kafka to MongoDB](../README.md)

**Scenario**: a CDC tool (here: Debezium) watches the loan table in the core banking database and writes every **insert, update and delete** to Kafka as a change event. Flink applies these changes to MongoDB, so that MongoDB stays a copy of the table, deletes included, and keeps a summary per loan type correct while rows change.

In 01-01 every message was a complete new version of a row, and there was no way to delete one. Here each message says **what happened** to a row.

```
                                                                              ┌─► bank.loan_account_cdc        (replica of the table)
DB table LNS.LOAN_ACCOUNT ─(Debezium)─► Kafka: lnsdb.LNS.LOAN_ACCOUNT ─► Flink ┤
                                                                              └─► bank.loan_type_summary_cdc   (count and balance per loan type)
```

There is no Debezium in the local environment: the data files contain change events in exactly the form Debezium writes them, and kcat sends them to Kafka.

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job; **focus on (1)**, the `debezium-json` source table |
| [data/01-snapshot.txt](data/01-snapshot.txt) | Batch 1: the initial snapshot, 3 rows (`op = r`) |
| [data/02-changes.txt](data/02-changes.txt) | Batch 2: one insert (`c`), one update (`u`), one delete (`d`) |

Each line is `key|value`: the key is the row's primary key (`{"acct_no":"LN0001"}`), as Debezium writes it, so all changes of one row go to the same partition and stay in order.

The environment must be running; see [Installation](../../README.md#installation).

## What a Debezium change event looks like

An update of LN0001's balance (formatted here; in the data file it is one line):

```json
{
  "before": {"acct_no": "LN0001", "customer_id": "C1001", "loan_type": "HOUSING", "outstanding_bal": 420000.00, "status": "ACTIVE"},
  "after":  {"acct_no": "LN0001", "customer_id": "C1001", "loan_type": "HOUSING", "outstanding_bal": 415000.00, "status": "ACTIVE"},
  "source": {"connector": "db2", "db": "LNSDB", "schema": "LNS", "table": "LOAN_ACCOUNT", "snapshot": "false", "ts_ms": 1795572060000},
  "op": "u",
  "ts_ms": 1795572060100
}
```

| Field | Meaning |
|---|---|
| `before` | The row before the change (`null` for an insert) |
| `after` | The row after the change (`null` for a delete) |
| `op` | `r` = read during the initial snapshot, `c` = create (insert), `u` = update, `d` = delete |
| `source` | Where the change came from: database, schema, table, time of the change (`ts_ms`), … |
| `ts_ms` | When Debezium processed the change |

## Key SQL (full version in [job.sql](job.sql))

**(1) The source table: `'format' = 'debezium-json'`**

```sql
CREATE TABLE loan_account_cdc (
  acct_no          STRING,
  customer_id      STRING,
  loan_type        STRING,
  outstanding_bal  DECIMAL(17, 2),
  status           STRING
) WITH (
  'connector' = 'kafka',
  'topic'     = 'lnsdb.LNS.LOAN_ACCOUNT',
  ...
  'format'    = 'debezium-json'
);
```

- The columns describe the **table row** (what is inside `before` / `after`), not the envelope.
- Flink turns every event into **changelog rows**:

| `op` | Becomes |
|---|---|
| `r`, `c` | INSERT of `after` |
| `u` | UPDATE: the old row (`before`) is taken back, the new row (`after`) is added |
| `d` | DELETE of `before` |

From here on the table behaves like a database table that changes over time, and every query on it stays correct when rows are updated or deleted.

**(2) Replica: pass every change through**

```sql
INSERT INTO loan_account_replica
SELECT acct_no, customer_id, loan_type, outstanding_bal, status
FROM loan_account_cdc;
```

The MongoDB sink has `PRIMARY KEY (acct_no)`, so an INSERT or UPDATE writes the document with `_id = acct_no`, and a **DELETE removes it**.

**(3) Summary: an aggregation on a changelog**

```sql
INSERT INTO loan_type_summary
SELECT loan_type, COUNT(*) AS loan_count, SUM(outstanding_bal) AS total_bal
FROM loan_account_cdc
GROUP BY loan_type;
```

When LN0001's balance changes from 420,000 to 415,000, Flink first subtracts 420,000 from the HOUSING total and then adds 415,000. When LN0002 is deleted, it is taken out of the count and the sum. When the last row of a group is deleted, the group's document is deleted as well.

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

**1. Send batch 1 (the snapshot)**

```powershell
docker exec kcat kcat -b broker:9092 -t lnsdb.LNS.LOAN_ACCOUNT -P -K '|' -l "/examples/01. Kafka to MongoDB/03-cdc-debezium-json/data/01-snapshot.txt"
```

**2. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/01. Kafka to MongoDB/03-cdc-debezium-json/job.sql"
```

**3. Check the result**

```powershell
'const d=db.getSiblingDB("bank"); print("--- loan_account_cdc ---"); d.loan_account_cdc.find().sort({_id:1}).forEach(x=>print(x._id+"  "+x.loan_type+"  balance="+x.outstanding_bal+"  status="+x.status)); print("--- loan_type_summary_cdc ---"); d.loan_type_summary_cdc.find().sort({_id:1}).forEach(x=>print(x._id+"  count="+x.loan_count+"  total="+x.total_bal))' | docker exec -i mongo mongosh --quiet
```

Result:

```
--- loan_account_cdc ---
LN0001  HOUSING  balance=420000.00  status=ACTIVE
LN0002  PERSONAL  balance=30000.00  status=ACTIVE
LN0003  HOUSING  balance=650000.00  status=ACTIVE
--- loan_type_summary_cdc ---
HOUSING  count=2  total=1070000.00
PERSONAL  count=1  total=30000.00
```

**4. Send batch 2: insert LN0004, update LN0001, delete LN0002**

```powershell
docker exec kcat kcat -b broker:9092 -t lnsdb.LNS.LOAN_ACCOUNT -P -K '|' -l "/examples/01. Kafka to MongoDB/03-cdc-debezium-json/data/02-changes.txt"
```

Run the query from step 3 again:

```
--- loan_account_cdc ---
LN0001  HOUSING  balance=415000.00  status=ACTIVE     ← updated
LN0003  HOUSING  balance=650000.00  status=ACTIVE
LN0004  CAR  balance=55000.00  status=ACTIVE          ← inserted
--- loan_type_summary_cdc ---
CAR  count=1  total=55000.00                          ← new group
HOUSING  count=2  total=1065000.00                    ← 1,070,000 − 420,000 + 415,000
```

LN0002 is gone from the replica, and PERSONAL is gone from the summary, because LN0002 was its only loan.

**5. Stop the job**: Flink UI (<http://localhost:8081>) → `example-01-cdc-debezium-json` → Cancel Job.

## Pitfall: do not put per-event metadata into a replica

The job in this folder deletes LN0002 correctly. It stops doing so if you add the time of the change to the replica, for example with this metadata column in both tables and in the `SELECT`:

```sql
source_ts  TIMESTAMP_LTZ(3) METADATA FROM 'value.source.timestamp' VIRTUAL
```

This was tested: with that column, after step 4 **LN0002 is still in `loan_account_cdc`**, while `loan_type_summary_cdc` is still correct.

**Why.** The source table has no primary key, so Flink puts an *upsert materializer* in front of the MongoDB sink (`EXPLAIN` shows `upsertMaterialize=[true]`). It remembers every row it has written, and when a DELETE comes in, it looks for a remembered row in which **every column is the same**. Only then is the delete passed on to MongoDB; otherwise it is dropped.

Without `source_ts` (the job as it is here):

| | acct_no | loan_type | outstanding_bal | status |
|---|---|---|---|---|
| Remembered (from the snapshot) | LN0002 | PERSONAL | 30000.00 | ACTIVE |
| DELETE (from `before`) | LN0002 | PERSONAL | 30000.00 | ACTIVE |

Identical → the delete is applied.

With `source_ts`:

| | acct_no | loan_type | outstanding_bal | status | source_ts |
|---|---|---|---|---|---|
| Remembered (from the snapshot) | LN0002 | PERSONAL | 30000.00 | ACTIVE | **09:00** |
| DELETE (from `before`) | LN0002 | PERSONAL | 30000.00 | ACTIVE | **10:02** |

`source_ts` is the time of each **event**, so it is different for the insert and for the delete → no match → the delete is dropped.

**In practice.** Debezium's `before` of a delete is the row as it was last written, so the row's own columns always match. Problems only come from values that describe the event rather than the row:

| Fine in a replica | Not in a replica |
|---|---|
| The table's own columns (`acct_no`, `outstanding_bal`, `status`, …), including a `last_updated` column if the table has one | Metadata that changes with every event: `value.source.timestamp`, `value.ingestion-timestamp` |

If you need the time of the last change in MongoDB, the simplest way is a `last_updated` column in the source table itself: it is part of `before` and `after`, so it matches.

## Notes for real Debezium topics

- **Message key**: Debezium uses the table's primary key as the message key, so all changes of one row land in the same partition, in order. Without that, an update could be processed before the insert of the same row.
- **Schema in the message**: if Debezium's Kafka Connect converter is set with `schemas.enable = true`, every message is wrapped as `{"schema": ..., "payload": ...}`. Add `'debezium-json.schema-include' = 'true'` to the source table in that case.
- **Decimals**: by default Debezium writes `DECIMAL` columns as encoded bytes, not as numbers. Set the Debezium connector option `decimal.handling.mode` to `string` or `double` so that Flink can read them as numbers, as in the sample data.
- **Avro with Schema Registry**: use `'format' = 'debezium-avro-confluent'` instead of `debezium-json`.

## Summary

| | 01-01 (plain JSON) | 01-03 (debezium-json) |
|---|---|---|
| A message is | The new version of a row | A change: insert, update or delete, with `before` and `after` |
| Deletes | Not possible | Applied to MongoDB |
| A `GROUP BY` on it | Counts every message, old versions included | Stays correct when rows change or are deleted |
