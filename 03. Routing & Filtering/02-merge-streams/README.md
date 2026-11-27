<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 03-02 Merge: combine several streams into one

[⬆ Examples home](../../README.md) | [03. Routing & Filtering](../README.md)

**Scenario**: the deposit, time-deposit and loan systems each write transactions to their own topic, **with different field names**. Downstream wants all transactions in one collection, in one format.

```
rf02.txn-deposit       (acct_no, txn_amt, txn_code ...) ──┐
rf02.txn-time-deposit  (td_no, amount, action ...)       ──┼─► Flink job ─► rf.rf02_txn_unified
rf02.txn-loan          (loan_no, repay_amt ...)           ──┘                (source_system, account_no, amount, ccy, txn_type, event_time)
```

Reference: [Merge many streams into one](https://developer.confluent.io/confluent-tutorials/merging/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/txn-deposit.txt](data/txn-deposit.txt) | Test messages, sent to Kafka topic `rf02.txn-deposit` |
| [data/txn-time-deposit.txt](data/txn-time-deposit.txt) | Test messages, sent to Kafka topic `rf02.txn-time-deposit` |
| [data/txn-loan.txt](data/txn-loan.txt) | Test messages, sent to Kafka topic `rf02.txn-loan` |

## Key SQL (full version in [job.sql](job.sql))

```sql
INSERT INTO txn_unified
SELECT 'DEPOSIT' AS source_system, acct_no AS account_no, txn_amt AS amount, ccy, txn_code AS txn_type, event_time
FROM txn_deposit
UNION ALL
SELECT 'TIME_DEPOSIT', td_no, amount, ccy, action, event_time
FROM txn_time_deposit
UNION ALL
SELECT 'LOAN', loan_no, repay_amt, 'SGD', 'REPAYMENT', event_time
FROM txn_loan;
```

- **Merging = `UNION ALL`**: the results of several SELECTs are appended together.
- Each SELECT **maps** its own system's fields to the unified format. `UNION ALL` requires every SELECT to have the **same number, order and types of columns**; column names come from the first SELECT.
- **`'DEPOSIT' AS source_system`** adds a constant column that records which system a row came from.
- Loan repayment messages have **no** currency or transaction type, so the constants `'SGD'` and `'REPAYMENT'` fill them in.
- `UNION ALL`, not `UNION`: `UNION` removes duplicates, which on a stream means keeping every row in state. That is expensive and not needed here.
- Alternative: three separate `INSERT INTO txn_unified SELECT ...` statements inside an `EXECUTE STATEMENT SET` give the same result.

**Why the primary key has three fields**: `PRIMARY KEY (source_system, account_no, event_time)`

- `account_no` alone is not enough: account numbers can collide across systems, and several transactions of the same account would overwrite each other.
- Adding `source_system` and `event_time` identifies one transaction uniquely.
- A multi-field key becomes a nested `_id` in MongoDB.

## Run (PowerShell)

**1. Send the sample data** (2 deposit, 2 time-deposit and 1 loan transaction)

```powershell
docker exec kcat kcat -b broker:9092 -t rf02.txn-deposit -P -l "/examples/03. Routing & Filtering/02-merge-streams/data/txn-deposit.txt"
docker exec kcat kcat -b broker:9092 -t rf02.txn-time-deposit -P -l "/examples/03. Routing & Filtering/02-merge-streams/data/txn-time-deposit.txt"
docker exec kcat kcat -b broker:9092 -t rf02.txn-loan -P -l "/examples/03. Routing & Filtering/02-merge-streams/data/txn-loan.txt"
```

**2. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Routing & Filtering/02-merge-streams/job.sql"
```

**3. Check the result**

```powershell
'db.getSiblingDB("rf").rf02_txn_unified.find().sort({_id:1}).forEach(x => print(x.source_system+"  "+x.account_no+"  "+x.amount+"  "+x.ccy+"  "+x.txn_type+"  "+x.event_time))' | docker exec -i mongo mongosh --quiet
```

**4. Stop the job**: Flink UI → `rf02-merge-streams` → Cancel Job

## Result

```
DEPOSIT  A1001  200.00  SGD  WITHDRAWAL  2026-11-26 09:00:00
DEPOSIT  A1002  1500.00  SGD  DEPOSIT  2026-11-26 09:05:00
LOAN  LN0001  5000.00  SGD  REPAYMENT  2026-11-26 09:02:00
TIME_DEPOSIT  TD5001  100000.00  SGD  PLACEMENT  2026-11-26 09:01:00
TIME_DEPOSIT  TD5002  20000.00  USD  MATURITY  2026-11-26 09:06:00
```

All 5 transactions are present, in one format. One document looks like this:

```
{
  _id: { source_system: 'DEPOSIT', account_no: 'A1001', event_time: '2026-11-26 09:00:00' },
  source_system: 'DEPOSIT', account_no: 'A1001', amount: Decimal128('200.00'), ccy: 'SGD', txn_type: 'WITHDRAWAL', ...
}
```

**About order**: `UNION ALL` only combines; it **does not guarantee order**. The three sources are read in parallel, and whichever is read first is written first. The query above sorts by `_id`, so the write order is not visible; without `.sort({_id:1})` the order may differ between runs.

## Try it yourself

- Add a `ccy` field to the loan messages, then change the SQL to use it instead of the constant `'SGD'`.
- Change the primary key to `account_no` only, send a new A1001 transaction to `rf02.txn-deposit`, and check whether the old one was overwritten.
