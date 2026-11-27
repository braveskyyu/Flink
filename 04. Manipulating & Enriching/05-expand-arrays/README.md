<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 04-05 Expand arrays into rows

[⬆ Examples home](../../README.md) | [04. Manipulating & Enriching](../README.md)

**Scenario**: one message per loan carries all its tranches in an array. Downstream wants **one document per tranche**.

```
me05.loan (LN0001: [T1, T2, T3]) ─► CROSS JOIN UNNEST ─► me.me05_tranche (LN0001-T1, LN0001-T2, LN0001-T3)
```

Reference: [Expand arrays into rows per element](https://developer.confluent.io/confluent-tutorials/array-expansion/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/loan.txt](data/loan.txt) | Test messages, sent to Kafka topic `me05.loan` |

## Key SQL (full version in [job.sql](job.sql))

A JSON array of objects is declared as an array of rows:

```sql
tranches  ARRAY<ROW<tranche_no STRING, amount DECIMAL(17, 2), status STRING>>
```

and expanded like this:

```sql
SELECT l.loan_no, t.tranche_no, l.customer_id, t.amount, t.status
FROM loan AS l
CROSS JOIN UNNEST(l.tranches) AS t (tranche_no, amount, status);
```

- **`UNNEST(l.tranches)`** turns the array of the current row into a small table: one row per element.
- **`CROSS JOIN`** combines each loan with every row of its own array, so a loan with 3 tranches becomes 3 rows that all carry `loan_no` and `customer_id`.
- **`AS t (tranche_no, amount, status)`** names the fields of each element.
- A loan with an **empty array** produces **no rows** with `CROSS JOIN`.
- The sink key is `(loan_no, tranche_no)`, because a tranche number is only unique within one loan.

## Run (PowerShell, from the examples folder)

**1. Send the sample data** (LN0001 with 3 tranches, LN0002 with 1, LN0003 with none)

```powershell
docker exec kcat kcat -b broker:9092 -t me05.loan -P -l "/examples/04. Manipulating & Enriching/05-expand-arrays/data/loan.txt"
```

**2. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Manipulating & Enriching/05-expand-arrays/job.sql"
```

**3. Check the result**

```powershell
'db.getSiblingDB("me").me05_tranche.find().sort({_id:1}).forEach(x => print(x.loan_no+"  "+x.tranche_no+"  "+x.customer_id+"  "+x.amount+"  "+x.status))' | docker exec -i mongo mongosh --quiet
```

**4. Stop the job**: Flink UI → `me05-expand-arrays` → Cancel Job

## Result

```
LN0001  T1  C1001  200000.00  DISBURSED
LN0001  T2  C1001  100000.00  DISBURSED
LN0001  T3  C1001  50000.00  PENDING
LN0002  T1  C1002  80000.00  DISBURSED
```

3 messages became 4 documents. LN0003 has no tranches, so it produces none.

## Try it yourself

- Keep loans without tranches as well: replace `CROSS JOIN UNNEST(...) AS t (...)` with `LEFT JOIN UNNEST(l.tranches) AS t (tranche_no, amount, status) ON TRUE`. LN0003 then appears with NULL tranche fields; since `tranche_no` is part of the sink key, change the key to a non-NULL value, e.g. select `COALESCE(t.tranche_no, '-')`.
- Count the tranches per loan instead: `CARDINALITY(l.tranches)`.
