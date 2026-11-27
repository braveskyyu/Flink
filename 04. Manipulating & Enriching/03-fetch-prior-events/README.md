<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 04-03 Fetch prior events by key

[⬆ Examples home](../../README.md) | [04. Manipulating & Enriching](../README.md)

**Scenario**: for every balance update, show the previous balance of the **same account**, the change, and flag drops of more than 50%.

```
me03.balance ─► LAG(balance) per account ─► me.me03_balance_change (MongoDB, primary key update_id)
```

Reference: [Fetch prior events by key](https://developer.confluent.io/confluent-tutorials/lagging-events/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/balance.txt](data/balance.txt) | Test messages, sent to Kafka topic `me03.balance` |

## Key SQL (full version in [job.sql](job.sql))

```sql
SELECT
  update_id, acct_no, event_time, balance, prev_balance,
  balance - prev_balance                         AS change,
  COALESCE(balance < prev_balance * 0.5, FALSE)  AS big_drop
FROM (
  SELECT update_id, acct_no, CAST(event_time AS TIMESTAMP(3)) AS event_time, balance,
         LAG(balance) OVER w AS prev_balance
  FROM balance
  WINDOW w AS (PARTITION BY acct_no ORDER BY event_time)
);
```

- **`LAG(balance) OVER w`**: the `balance` of the previous row in window `w`.
- **`WINDOW w AS (PARTITION BY acct_no ORDER BY event_time)`**: `w` is the rows of the same account, ordered by event time. `ORDER BY` must be a time attribute, so `event_time` has a watermark, and a row is processed once the watermark passes it.
- The first update of an account has **no previous row**, so `prev_balance` is NULL, and so is `change`. `COALESCE(..., FALSE)` turns the NULL comparison into `false`.
- A LAG result cannot be used in `WHERE` or a calculation in the **same** SELECT, so the flag is computed in an outer query.
- `LAG(balance, 2)` would give the row before the previous one.

## Run (PowerShell, from the examples folder)

**1. Create the input topic with 1 partition**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic me03.balance --partitions 1
```

**2. Send the sample data**

```powershell
docker exec kcat kcat -b broker:9092 -t me03.balance -P -l "/examples/04. Manipulating & Enriching/03-fetch-prior-events/data/balance.txt"
```

The last message (U6, account A9999 at 11:00) only moves the watermark forward so the earlier updates are processed.

**3. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Manipulating & Enriching/03-fetch-prior-events/job.sql"
```

**4. Check the result**

```powershell
'db.getSiblingDB("me").me03_balance_change.find().sort({event_time:1}).forEach(x => print(x._id+"  "+x.acct_no+"  "+x.event_time.toISOString().substr(11,5)+"  balance="+x.balance+"  prev="+x.prev_balance+"  change="+x.change+"  big_drop="+x.big_drop))' | docker exec -i mongo mongosh --quiet
```

**5. Stop the job**: Flink UI → `me03-fetch-prior-events` → Cancel Job

## Result

```
U1  A1001  10:00  balance=5000.00  prev=null  change=null  big_drop=false
U2  A1002  10:05  balance=800.00  prev=null  change=null  big_drop=false
U3  A1001  10:10  balance=4200.00  prev=5000.00  change=-800.00  big_drop=false
U4  A1001  10:20  balance=300.00  prev=4200.00  change=-3900.00  big_drop=true
U5  A1002  10:30  balance=900.00  prev=800.00  change=100.00  big_drop=false
```

- Each account has its own chain: U3's previous row is U1 (A1001), not U2.
- U4 dropped from 4,200 to 300 (more than 50%) and is flagged.
- U6 (A9999, 11:00) is not in the output yet: the watermark (10:59:55) has not passed it.

## Try it yourself

- Add `LAG(balance, 2) OVER w AS prev2_balance` to the inner query and to the sink table.
- Add `LEAD(balance) OVER w`. Does it work on a stream? (Hint: it would need a row from the future.)
