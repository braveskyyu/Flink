<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-06 OVER aggregations

[⬆ Examples home](../../README.md) | [05. Aggregations](../README.md)

**Scenario**: a velocity check. For each card transaction, count the transactions and the spend of the same card in the hour up to and including it, and flag 4 or more transactions in an hour.

```
ag06.card_txn ─► COUNT / SUM OVER the preceding hour, per card ─► agg.ag06_txn_velocity (MongoDB, one document per transaction)
```

Reference: [OVER aggregations](https://developer.confluent.io/confluent-tutorials/over-aggregations/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/card-txn.txt](data/card-txn.txt) | Test messages, sent to Kafka topic `ag06.card_txn` |

## GROUP BY / windows vs OVER

| | GROUP BY or window aggregation | OVER aggregation |
|---|---|---|
| Output | One row per group or window | **One row per input row**, with aggregate columns added |
| Question it answers | "How much in this hour?" | "How much in the hour before this transaction?" |

## Key SQL (full version in [job.sql](job.sql))

```sql
SELECT txn_id, card_no, CAST(event_time AS TIMESTAMP(3)) AS event_time, amount,
       COUNT(*)    OVER w AS txn_count_1h,
       SUM(amount) OVER w AS spend_1h
FROM card_txn
WINDOW w AS (
  PARTITION BY card_no
  ORDER BY event_time
  RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW
)
```

- **`PARTITION BY card_no`**: each card separately. Without it, all cards are aggregated together.
- **`ORDER BY event_time`**: required, and it must be a time attribute.
- **`RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW`**: the frame is defined by time, i.e. rows from one hour before the current row up to the current row. `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW` would instead mean "the current row and the 2 before it".
- The flag `txn_count_1h >= 4` is computed in an outer query, on the inner query's columns.

## Run (PowerShell, from the examples folder)

**1. Create the input topic with 1 partition**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ag06.card_txn --partitions 1
```

**2. Send the sample data** (CARD-9 at 12:00 only moves the watermark)

```powershell
docker exec kcat kcat -b broker:9092 -t ag06.card_txn -P -l "/examples/05. Aggregations/06-over-aggregations/data/card-txn.txt"
```

**3. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/06-over-aggregations/job.sql"
```

**4. Check the result**

```powershell
'db.getSiblingDB("agg").ag06_txn_velocity.find().sort({event_time:1}).forEach(x => print(x._id+"  "+x.card_no+"  "+x.event_time.toISOString().substr(11,5)+"  amount="+x.amount+"  count_1h="+x.txn_count_1h+"  spend_1h="+x.spend_1h+"  high_velocity="+x.high_velocity))' | docker exec -i mongo mongosh --quiet
```

**5. Stop the job**: Flink UI → `ag06-over-aggregations` → Cancel Job

## Result

```
K01  CARD-1  10:00  amount=100.00  count_1h=1  spend_1h=100.00  high_velocity=false
K02  CARD-2  10:10  amount=300.00  count_1h=1  spend_1h=300.00  high_velocity=false
K03  CARD-1  10:20  amount=50.00  count_1h=2  spend_1h=150.00  high_velocity=false
K04  CARD-1  10:40  amount=80.00  count_1h=3  spend_1h=230.00  high_velocity=false
K05  CARD-1  10:50  amount=900.00  count_1h=4  spend_1h=1130.00  high_velocity=true
K06  CARD-1  11:30  amount=20.00  count_1h=3  spend_1h=1000.00  high_velocity=false
```

- K05 is CARD-1's 4th transaction within an hour (10:00, 10:20, 10:40, 10:50) and is flagged.
- For K06 at 11:30 the frame is 10:30–11:30, so only K04, K05 and K06 count.
- CARD-2's transaction is not counted for CARD-1.

## Try it yourself

- Change the frame to `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW` and compare `count_1h`.
- Add `AVG(amount) OVER w` and flag transactions much larger than the card's recent average.
