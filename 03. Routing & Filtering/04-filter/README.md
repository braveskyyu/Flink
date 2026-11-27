<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 03-04 Filter

[⬆ Examples home](../../README.md) | [03. Routing & Filtering](../README.md)

**Scenario**: from all transactions, pick the ones that need a **manual review**. The rule:
- SGD transactions
- amount ≥ 10,000
- channel is ONLINE or BRANCH
- remark does not contain `TEST` (exclude test data)

```
rf04.txn (Kafka) ─► WHERE condition ─► rf.rf04_txn_review (MongoDB, primary key txn_id)
```

Reference: [Filter a stream of events](https://developer.confluent.io/confluent-tutorials/filtering/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/txn.txt](data/txn.txt) | Test messages, sent to Kafka topic `rf04.txn` |

## Key SQL (full version in [job.sql](job.sql))

```sql
INSERT INTO txn_review
SELECT *
FROM txn
WHERE ccy = 'SGD'
  AND amount >= 10000
  AND channel IN ('ONLINE', 'BRANCH')
  AND COALESCE(remark, '') NOT LIKE '%TEST%';
```

Filtering is just `WHERE`, **written exactly as in regular database SQL**. This is the easiest part of Flink SQL to pick up.

The one thing to watch is **NULL**:
- `remark NOT LIKE '%TEST%'`: when remark is NULL, the result is neither true nor false but "unknown". WHERE only keeps rows that are true, so **transactions with a NULL remark are silently filtered out**.
- `COALESCE(remark, '')` treats NULL as an empty string, which does not contain TEST, so the condition is true and the transaction is kept.

## Run (PowerShell)

**1. Send the sample data**

```powershell
docker exec kcat kcat -b broker:9092 -t rf04.txn -P -l "/examples/03. Routing & Filtering/04-filter/data/txn.txt"
```

What the sample data covers:

| Txn | Channel | Amount | Currency | Remark | Expected | Why |
|---|---|---|---|---|---|---|
| T101 | ONLINE | 15,000 | SGD | rent | ✅ | Meets every condition |
| T102 | ATM | 20,000 | SGD | null | ❌ | Wrong channel |
| T103 | BRANCH | 9,999.99 | SGD | car | ❌ | One cent below 10,000 |
| T104 | ONLINE | 50,000 | USD | invest | ❌ | Not SGD |
| T105 | BRANCH | 120,000 | SGD | **null** | ✅ | Kept only thanks to COALESCE |
| T106 | ONLINE | 30,000 | SGD | UAT TEST | ❌ | Test data |

**2. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Routing & Filtering/04-filter/job.sql"
```

**3. Check the result**

```powershell
'db.getSiblingDB("rf").rf04_txn_review.find().forEach(x => printjson(x))' | docker exec -i mongo mongosh --quiet
```

**4. Stop the job**: Flink UI → `rf04-filter` → Cancel Job

## Result

```
{
  _id: 'T101',
  acct_no: 'A1001',
  amount: Decimal128('15000.00'),
  ccy: 'SGD',
  channel: 'ONLINE',
  event_time: '2026-11-26 09:00:00',
  remark: 'rent',
  txn_id: 'T101'
}
{
  _id: 'T105',
  acct_no: 'A1005',
  amount: Decimal128('120000.00'),
  ccy: 'SGD',
  channel: 'BRANCH',
  event_time: '2026-11-26 09:04:00',
  remark: null,
  txn_id: 'T105'
}
```

## Try it yourself

- Change `COALESCE(remark, '')` back to `remark` and run again (clear the data first, see the [top-level README](../README.md)). T105 disappears. This is a common bug that is hard to spot.
- Query interactively: drop `-f "/examples/03. Routing & Filtering/04-filter/job.sql"` from the submit command. At the `Flink SQL>` prompt, paste the `CREATE TABLE txn ...` statement from job.sql, then run `SELECT * FROM txn WHERE amount >= 10000;`. The result is shown right in the terminal, which is handy for trying out conditions.
