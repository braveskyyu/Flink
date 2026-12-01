<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-06 End-to-end exactly-once

[⬆ Examples home](../../README.md) | [05. Fault Tolerance & Recovery](../README.md)

**Scenario**: a job checks transactions and writes them, with a `large_txn` flag, to a Kafka topic for downstream systems (e.g. an alerting service). After a TaskManager crash, does a downstream system receive some transactions **twice**? The job writes the same output twice, once **at-least-once** and once **exactly-once**, so you can compare.

```
                 ┌─► ft06.txn-checked-alo   at-least-once: duplicates after a failure
ft06.txn ─► Flink┤
                 └─► ft06.txn-checked-eo    exactly-once: Kafka transactions, no duplicates
```

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job: one source, two Kafka sinks with different delivery guarantees |
| [data/txn-1.txt](data/txn-1.txt) | Batch 1: E01 to E05 |
| [data/txn-2.txt](data/txn-2.txt) | Batch 2: E06 to E08, sent just before the crash |

## What "end-to-end" means

Checkpoints ([05-01](../01-checkpoint-auto-restart/README.md)) make the **state** exactly-once: after a failure, the Kafka offsets and the state go back to the same checkpoint, and every message is counted once. But the records sent **out** of the job since that checkpoint have already left. They are sent again after the restart. Whether the downstream system sees them twice depends on the sink:

| Sink | Guarantee | Result after a failure |
|---|---|---|
| Kafka, `'sink.delivery-guarantee' = 'at-least-once'` | At least once | Records since the last checkpoint appear **twice** |
| Kafka, `'sink.delivery-guarantee' = 'exactly-once'` | Exactly once | Each record appears once, for consumers that read with `read_committed` |
| MongoDB with a primary key (all the other examples) | At least once (the connector does not support exactly-once) | Writing the same document again overwrites it with the same value: the **result** is correct (idempotent writes) |
| MongoDB without a primary key (append) | At least once | Duplicate documents |

## How the exactly-once Kafka sink works

```
checkpoint 2 ─────────────────────────── checkpoint 3 ──────────────
   │ commit transaction 2                   │ commit transaction 3
   │ start transaction 3                    │ start transaction 4
   │ E06, E07, E08 written into transaction 3 (not visible to read_committed consumers yet)
```

- Records are written to Kafka right away, but inside a **Kafka transaction**.
- The transaction is **committed when the checkpoint completes**. Only then do `read_committed` consumers see the records.
- If the job fails before that, the transaction is **aborted** when the job restarts. The records stay in the log, but `read_committed` consumers skip them. The job then reprocesses the messages from the checkpoint and writes them again, into a new transaction.

## Key SQL (full version in [job.sql](job.sql))

```sql
-- (1) At-least-once
  'sink.delivery-guarantee' = 'at-least-once'

-- (2) Exactly-once
  'sink.delivery-guarantee'           = 'exactly-once',
  'sink.transactional-id-prefix'      = 'ft06-eo',
  'properties.transaction.timeout.ms' = '900000'
```

| Option | Why |
|---|---|
| `sink.transactional-id-prefix` | Kafka identifies transactions by an ID; Flink builds them from this prefix. Use a different prefix for every job that writes to the same Kafka cluster. |
| `properties.transaction.timeout.ms` | How long Kafka keeps an open transaction before it aborts it. The Kafka broker allows at most `transaction.max.timeout.ms` (default: 15 minutes), and the Flink sink asks for more by default. This was tested: without this line the job fails again and again with *The transaction timeout is larger than the maximum value allowed by the broker (as configured by transaction.max.timeout.ms)*. It must also be longer than the longest time between two checkpoints, including restarts, or Kafka aborts transactions that Flink still wants to commit. |

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

> ⚠️ Step 5 stops the TaskManager, so **all** running jobs are stopped. Cancel other jobs first.

**1. Send batch 1 and submit the job**

```powershell
docker exec kcat kcat -b broker:9092 -t ft06.txn -P -l "/examples/05. Fault Tolerance & Recovery/06-end-to-end-exactly-once/data/txn-1.txt"
```

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/06-end-to-end-exactly-once/job.sql"
```

**2. Wait for a checkpoint**: Flink UI (<http://localhost:8081>) → `ft06-end-to-end-exactly-once` → **Checkpoints** tab, until there is a completed checkpoint (at most 30 s).

**3. Read the output topics** (the sorting puts duplicates next to each other)

At-least-once:

```powershell
docker exec kcat kcat -b broker:9092 -t ft06.txn-checked-alo -C -e -q -o beginning -f '%s\n' | Sort-Object
```

Exactly-once, read as a downstream consumer should (`read_committed`):

```powershell
docker exec kcat kcat -b broker:9092 -t ft06.txn-checked-eo -C -e -q -o beginning -f '%s\n' -X isolation.level=read_committed | Sort-Object
```

Exactly-once, read including records of open or aborted transactions (`read_uncommitted`):

```powershell
docker exec kcat kcat -b broker:9092 -t ft06.txn-checked-eo -C -e -q -o beginning -f '%s\n' -X isolation.level=read_uncommitted | Sort-Object
```

All three show the same 5 records:

```
{"txn_id":"E01","acct_no":"A1001","amount":120,"large_txn":false}
{"txn_id":"E02","acct_no":"A1002","amount":15000,"large_txn":true}
{"txn_id":"E03","acct_no":"A1001","amount":80,"large_txn":false}
{"txn_id":"E04","acct_no":"A1003","amount":2500,"large_txn":false}
{"txn_id":"E05","acct_no":"A1002","amount":40,"large_txn":false}
```

**4. Right after the next checkpoint completes, send batch 2**, then run the three commands of step 3 again

```powershell
docker exec kcat kcat -b broker:9092 -t ft06.txn -P -l "/examples/05. Fault Tolerance & Recovery/06-end-to-end-exactly-once/data/txn-2.txt"
```

| Topic, read as | Records | |
|---|---|---|
| `ft06.txn-checked-alo` | E01–E08 | written right away |
| `ft06.txn-checked-eo`, `read_committed` | E01–E05 | E06–E08 are in a transaction that is not committed yet |
| `ft06.txn-checked-eo`, `read_uncommitted` | E01–E08 | the open transaction is visible |

This is the price of exactly-once: output becomes visible only when a checkpoint completes, so up to one checkpoint interval (here 30 s) later.

**5. Crash the TaskManager**, quickly, before the next checkpoint

```powershell
docker compose kill taskmanager
```

The last completed checkpoint was taken **before** batch 2. Transaction 3 with E06–E08 is still open.

**6. Start the TaskManager again**

```powershell
docker compose start taskmanager
```

Wait until the job is `RUNNING` again and a **new** checkpoint has completed: in the Checkpoints tab, *Overview* shows the checkpoint it restored from under **Latest Restore**, and **History** shows a newer completed checkpoint. In the test this took about 30 seconds.

**7. Read the output topics again** (the three commands of step 3)

At-least-once: E06, E07 and E08 are there **twice**:

```
{"txn_id":"E01","acct_no":"A1001","amount":120,"large_txn":false}
{"txn_id":"E02","acct_no":"A1002","amount":15000,"large_txn":true}
{"txn_id":"E03","acct_no":"A1001","amount":80,"large_txn":false}
{"txn_id":"E04","acct_no":"A1003","amount":2500,"large_txn":false}
{"txn_id":"E05","acct_no":"A1002","amount":40,"large_txn":false}
{"txn_id":"E06","acct_no":"A1003","amount":12000,"large_txn":true}
{"txn_id":"E06","acct_no":"A1003","amount":12000,"large_txn":true}
{"txn_id":"E07","acct_no":"A1001","amount":60,"large_txn":false}
{"txn_id":"E07","acct_no":"A1001","amount":60,"large_txn":false}
{"txn_id":"E08","acct_no":"A1004","amount":500,"large_txn":false}
{"txn_id":"E08","acct_no":"A1004","amount":500,"large_txn":false}
```

Exactly-once, `read_committed`: every transaction **once**:

```
{"txn_id":"E01","acct_no":"A1001","amount":120,"large_txn":false}
{"txn_id":"E02","acct_no":"A1002","amount":15000,"large_txn":true}
{"txn_id":"E03","acct_no":"A1001","amount":80,"large_txn":false}
{"txn_id":"E04","acct_no":"A1003","amount":2500,"large_txn":false}
{"txn_id":"E05","acct_no":"A1002","amount":40,"large_txn":false}
{"txn_id":"E06","acct_no":"A1003","amount":12000,"large_txn":true}
{"txn_id":"E07","acct_no":"A1001","amount":60,"large_txn":false}
{"txn_id":"E08","acct_no":"A1004","amount":500,"large_txn":false}
```

Exactly-once, `read_uncommitted`: the same 11 records as at-least-once. The aborted transaction 3 is still in the topic; only `read_committed` consumers skip it.

What happened: the job went back to the checkpoint before batch 2 and read E06–E08 from Kafka again. The at-least-once sink had already sent them, so they were sent a second time. The exactly-once sink had sent them in transaction 3, which was aborted, so only the second copy (in a new transaction) was committed.

**8. Stop the job**: Flink UI → `ft06-end-to-end-exactly-once` → Cancel Job

## Downstream consumers must read committed

Exactly-once only holds for consumers that read with `isolation.level = read_committed`:

| Client | Default `isolation.level` |
|---|---|
| kcat and other librdkafka-based clients | `read_committed` |
| Java Kafka consumer (`KafkaConsumer`) | **`read_uncommitted`**: it sees aborted records, i.e. the duplicates |
| Flink Kafka source | **`read_uncommitted`**, unless the table sets `'properties.isolation.level' = 'read_committed'` |

The Flink row was tested on the topic after step 7: a Flink SQL query counted **11** records with the default and **8** with `read_committed`.

So whoever reads the topic, including another Flink job, has to set `read_committed` too. Agree on it as part of the topic's contract.

## Which one to use

| | At-least-once + idempotent sink | Exactly-once (Kafka transactions) |
|---|---|---|
| Duplicates after a failure | Overwritten (MongoDB upsert by key) | None, for `read_committed` consumers |
| Latency of the output | Immediate | Up to one checkpoint interval |
| Needs from consumers | Nothing | `read_committed` |
| Typical use | Writing to a database with a key (all other examples here) | Kafka-to-Kafka pipelines where every event must arrive once, e.g. events that trigger payments or alerts |

## Summary

- Checkpoints make the **state** exactly-once. End-to-end exactly-once also needs a sink that either **overwrites** (idempotent writes by key) or **commits with the checkpoint** (transactions).
- An at-least-once Kafka sink produces duplicates after a failure: in the test, E06–E08 twice.
- The exactly-once Kafka sink commits with each checkpoint: no duplicates, but output is delayed by up to one checkpoint interval, and consumers must use `read_committed`.
- Set `properties.transaction.timeout.ms` to 15 minutes or less (or raise the broker limit), and a unique `sink.transactional-id-prefix` per job.
