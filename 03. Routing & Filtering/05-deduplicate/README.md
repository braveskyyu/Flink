<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 03-05 Deduplicate: remove duplicate events

[⬆ Examples home](../../README.md) | [03. Routing & Filtering](../README.md)

**Scenario**: because of retries and replays, the payment system sent the same payment (same `txn_id`) several times. Downstream must process each payment only once, e.g. to send an SMS or post to the ledger.

```
rf05.payment (P001 ×3, P002 ×2, P003, P004) ─► deduplicate ─► rf.rf05_payment_dedup (one per txn_id)
   (Kafka)                                                      (MongoDB, primary key txn_id)
```

Reference: [Deduplicate events](https://developer.confluent.io/confluent-tutorials/deduplication/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/payment.txt](data/payment.txt) | Test messages, sent to Kafka topic `rf05.payment` |

## Key SQL (full version in [job.sql](job.sql))

```sql
SELECT txn_id, acct_no, amount, event_time
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY event_time ASC) AS rn
  FROM payment
)
WHERE rn = 1;
```

This is Flink's **standard pattern**; it is worth memorising its shape:

| Part | Meaning |
|---|---|
| `PARTITION BY txn_id` | What counts as "the same event": the same txn_id |
| `ORDER BY event_time ASC` | What to sort by: **must be a time attribute** (here, the event time with a watermark). ASC keeps the earliest row, DESC keeps the latest |
| `WHERE rn = 1` | Keep only the top row of each group |

Flink remembers in state which row it currently keeps for each txn_id, and compares every new row with the same txn_id against it by event time.

## Why the output contains updates

When keeping the first row by **event time**, a P001 at 10:00:05 may arrive first, and later a P001 at 10:00:00 (earlier, just late). The "first" row must then be **changed** to the late one.

So this query does not only add rows; it can also **update** them. That puts a requirement on the sink:

| Sink | Accepts updates? | Result |
|---|---|---|
| MongoDB (primary key `txn_id`) | ✅ Yes, overwrites by `_id` | Used in this case |
| Plain Kafka topic | ❌ Inserts only | Cannot be used directly |
| upsert-kafka (with primary key) | ✅ Yes | Another option |

If the sink only accepts inserts, an alternative is to deduplicate by **processing time** (`proc_time AS PROCTIME()`, `ORDER BY proc_time ASC`): the first row to arrive wins and never changes, so the output is insert-only. The trade-off is that "first" then means first to **arrive**, not earliest event time.

## How this differs from version-based "keep latest"

| | Keep the latest version (Top-N) | This case (Deduplication) |
|---|---|---|
| Goal | Several **versions** of one account; keep the **newest** | Several **copies** of one event; keep the **first** |
| Sort by | `ORDER BY version DESC` (any business column) | `ORDER BY event_time ASC` (must be a time attribute) |
| Flink calls it | Top-N (N = 1) | Deduplication |

The two look almost identical; Flink executes them differently depending on whether ORDER BY uses a time attribute.

## Run (PowerShell)

**1. Create the input topic with 1 partition** (see the [top-level README](../README.md) for why)

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic rf05.payment --partitions 1
```

**2. Send the sample data** (7 messages; P001 appears 3 times and P002 twice)

```powershell
docker exec kcat kcat -b broker:9092 -t rf05.payment -P -l "/examples/03. Routing & Filtering/05-deduplicate/data/payment.txt"
```

**3. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Routing & Filtering/05-deduplicate/job.sql"
```

**4. Check the result**

```powershell
'db.getSiblingDB("rf").rf05_payment_dedup.find().forEach(x => printjson(x))' | docker exec -i mongo mongosh --quiet
```

**5. Stop the job**: Flink UI → `rf05-deduplicate` → Cancel Job

## Result

```
{ _id: 'P001', acct_no: 'A1001', amount: Decimal128('100.00'),  event_time: ISODate('2026-11-26T10:00:00.000Z'), txn_id: 'P001' }
{ _id: 'P002', acct_no: 'A1002', amount: Decimal128('250.00'),  event_time: ISODate('2026-11-26T10:00:10.000Z'), txn_id: 'P002' }
{ _id: 'P003', acct_no: 'A1001', amount: Decimal128('75.50'),   event_time: ISODate('2026-11-26T10:00:20.000Z'), txn_id: 'P003' }
{ _id: 'P004', acct_no: 'A1003', amount: Decimal128('3000.00'), event_time: ISODate('2026-11-26T10:00:30.000Z'), txn_id: 'P004' }
```

7 messages, 4 left after deduplication.

## Try it yourself

- Append a P003 with an **earlier event time** to `payment.txt`, e.g. `"event_time":"2026-11-26 10:00:15"` and `"amount":70.00`. Run again (clear the data first, see the [top-level README](../README.md)) and check whether P003 in MongoDB was changed to this row. That is an "update".
- Change `ASC` to `DESC` (keep the latest row), run again and compare.

## Does state grow forever?

Yes. Flink has to remember every txn_id it has seen. In production a state TTL is usually set, e.g. `SET 'table.exec.state.ttl' = '1 d';`, meaning duplicates are removed within 1 day and older txn_ids are forgotten.
