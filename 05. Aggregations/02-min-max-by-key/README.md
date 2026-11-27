<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-02 Min or max value by key

[⬆ Examples home](../../README.md) | [05. Aggregations](../README.md)

**Scenario**: the smallest and largest transaction per account, kept up to date.

```
ag02.txn ─► GROUP BY acct_no: MIN / MAX ─► agg.ag02_txn_min_max (MongoDB, one document per account)
```

Reference: [Min or max field value by key](https://developer.confluent.io/confluent-tutorials/aggregating-minmax/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/txn.txt](data/txn.txt) | Test messages, sent to Kafka topic `ag02.txn` |

## Key SQL (full version in [job.sql](job.sql))

```sql
INSERT INTO txn_min_max
SELECT acct_no, MIN(amount) AS min_amount, MAX(amount) AS max_amount, COUNT(*) AS txn_count
FROM txn
GROUP BY acct_no;
```

`MIN` and `MAX` behave like `COUNT` in [05-01](../01-count-by-key/README.md): an updating result per account, kept in state. Several aggregates can be computed in the same `GROUP BY`.

## Run (PowerShell, from the examples folder)

**1. Send the sample data**

```powershell
docker exec kcat kcat -b broker:9092 -t ag02.txn -P -l "/examples/05. Aggregations/02-min-max-by-key/data/txn.txt"
```

**2. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/02-min-max-by-key/job.sql"
```

**3. Check the result**

```powershell
'db.getSiblingDB("agg").ag02_txn_min_max.find().sort({_id:1}).forEach(x => print(x.acct_no+"  min="+x.min_amount+"  max="+x.max_amount+"  count="+x.txn_count))' | docker exec -i mongo mongosh --quiet
```

**4. Stop the job**: Flink UI → `ag02-min-max-by-key` → Cancel Job

## Result

```
A1001  min=35.50  max=980.00  count=3
A1002  min=40.00  max=2500.00  count=2
A1003  min=75.00  max=75.00  count=1
```

A1003 has a single transaction, so its min and max are the same.

## Try it yourself

- In Kafka UI, send `{"txn_id":"T07","acct_no":"A1001","amount":5000.00}` to `ag02.txn` and check that A1001's `max` changes.
- Add `MAX(amount) - MIN(amount) AS spread`.
