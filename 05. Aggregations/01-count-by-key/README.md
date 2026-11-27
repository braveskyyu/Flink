<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-01 Count events by key

[⬆ Examples home](../../README.md) | [05. Aggregations](../README.md)

**Scenario**: a continuously updated transaction count and total amount per account.

```
ag01.txn ─► GROUP BY acct_no ─► agg.ag01_txn_count (MongoDB, one document per account)
```

Reference: [Count events by key](https://developer.confluent.io/confluent-tutorials/aggregating-count/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/txn.txt](data/txn.txt) | Test messages, sent to Kafka topic `ag01.txn` |
| [data/txn-more.txt](data/txn-more.txt) | Second batch of test messages, sent to Kafka topic `ag01.txn` |

## Key SQL (full version in [job.sql](job.sql))

```sql
INSERT INTO txn_count
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;
```

- On a stream, `GROUP BY` **never finishes**. Flink keeps the running count and sum per account in state, and every new transaction produces an **updated** row for its account.
- The sink has `PRIMARY KEY (acct_no)`, so each update overwrites that account's document.
- `COUNT(*)` counts rows; `COUNT(column)` counts only non-NULL values of that column.

## Run (PowerShell, from the examples folder)

**1. Send batch 1** (6 transactions over 3 accounts)

```powershell
docker exec kcat kcat -b broker:9092 -t ag01.txn -P -l "/examples/05. Aggregations/01-count-by-key/data/txn.txt"
```

**2. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/01-count-by-key/job.sql"
```

**3. Check the result**

```powershell
'db.getSiblingDB("agg").ag01_txn_count.find().sort({_id:1}).forEach(x => print(x.acct_no+"  count="+x.txn_count+"  total="+x.total_amount))' | docker exec -i mongo mongosh --quiet
```

```
A1001  count=3  total=200.00
A1002  count=2  total=400.00
A1003  count=1  total=75.00
```

**4. Send batch 2** (one more for A1002, a first one for A1004) and run the query from step 3 again

```powershell
docker exec kcat kcat -b broker:9092 -t ag01.txn -P -l "/examples/05. Aggregations/01-count-by-key/data/txn-more.txt"
```

```
A1001  count=3  total=200.00
A1002  count=3  total=500.00
A1003  count=1  total=75.00
A1004  count=1  total=500.00
```

A1002's document was **updated** in place (2 → 3); A1004 was added.

**5. Stop the job**: Flink UI → `ag01-count-by-key` → Cancel Job

## Try it yourself

- Add `COUNT(DISTINCT ...)` or `AVG(amount)`.
- Add `HAVING COUNT(*) >= 3` to keep only busy accounts. What happens in MongoDB when an account crosses the threshold?
