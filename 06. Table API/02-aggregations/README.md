<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 06-02 Aggregations with the Table API

[⬆ Examples home](../../README.md) | [06. Table API](../README.md)

**Scenario**: from one stream of transactions, a running count and total per account (as in [04-01](../../04.%20Aggregations/01-count-by-key/README.md)) and hourly totals per channel (as in [04-03](../../04.%20Aggregations/03-tumbling-windows/README.md)), both in one job that reads Kafka once.

```
                 ┌─► groupBy acct_no                    ─► tapi.ta02_account_totals  (updated with every transaction)
ta02.txn ─► Java ┤
                 └─► 1-hour Tumble window per channel   ─► tapi.ta02_hourly_volume   (written when the hour is complete)
```

## Files

| File | Purpose |
|---|---|
| [Aggregations.java](Aggregations.java) | The Java program |
| [data/txn.txt](data/txn.txt) | 8 test transactions between 10:05 and 12:10, sent to Kafka topic `ta02.txn` |

## Key code (full version in [Aggregations.java](Aggregations.java))

**(1) Event time and watermark in the schema**

```java
.column("event_time", DataTypes.TIMESTAMP(3))
.watermark("event_time", "event_time - INTERVAL '5' SECOND")
```

The same as `WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND` in `CREATE TABLE`. The watermark expression is written as a SQL string.

**(2) Running total per account**

```java
Table accountTotals = txn
        .groupBy($("acct_no"))
        .select(
                $("acct_no"),
                $("txn_id").count().as("txn_count"),
                $("amount").sum().as("total_amount"));
```

```sql
SELECT acct_no, COUNT(txn_id) AS txn_count, SUM(amount) AS total_amount FROM txn GROUP BY acct_no
```

**(3) Hourly totals per channel**

```java
Table hourlyVolume = txn
        .window(Tumble.over(lit(1).hours()).on($("event_time")).as("w"))
        .groupBy($("channel"), $("w"))
        .select(
                $("channel"),
                $("w").start().as("window_start"),
                $("w").end().as("window_end"),
                $("txn_id").count().as("txn_count"),
                $("amount").sum().as("total_amount"));
```

- `Tumble.over(lit(1).hours()).on($("event_time")).as("w")`: 1-hour tumbling windows on `event_time`, named `w`.
- `.groupBy($("channel"), $("w"))`: one result per channel per window.
- `$("w").start()` / `$("w").end()`: the window bounds, like `window_start` / `window_end` in SQL.

As in SQL, a window is written once, when the watermark passes its end.

**(4) Two outputs, one job**

```java
StatementSet statements = tEnv.createStatementSet();
statements.add(accountTotals.insertInto("account_totals"));
statements.add(hourlyVolume.insertInto("hourly_volume"));
statements.execute();
```

The same as `EXECUTE STATEMENT SET BEGIN INSERT ...; INSERT ...; END;`. Calling `executeInsert` twice instead would submit two separate jobs, each reading the topic.

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

**1. Build the jar**, if not done yet ([details](../README.md#build-the-jar-once))

```powershell
docker build --output "type=local,dest=06. Table API/target" "06. Table API"
```

**2. Create the input topic with 1 partition** (see [04. Aggregations](../../04.%20Aggregations/README.md) for why windows need it here)

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ta02.txn --partitions 1
```

**3. Send the sample data** (the last transaction, 12:10, moves the watermark past 12:00)

```powershell
docker exec kcat kcat -b broker:9092 -t ta02.txn -P -l "/examples/06. Table API/02-aggregations/data/txn.txt"
```

**4. Submit the program**

```powershell
docker compose run --rm sql-client bin/flink run -d -c com.example.tableapi.Aggregations "/examples/06. Table API/target/table-api-examples.jar"
```

**5. Check the result**

```powershell
'const d=db.getSiblingDB("tapi"); print("--- ta02_account_totals ---"); d.ta02_account_totals.find().sort({_id:1}).forEach(x => print(x._id + "  count=" + x.txn_count + "  total=" + x.total_amount)); print("--- ta02_hourly_volume ---"); d.ta02_hourly_volume.find().sort({window_start:1, channel:1}).forEach(x => print(x.window_start.toISOString().substr(11,5) + "-" + x.window_end.toISOString().substr(11,5) + "  " + x.channel + "  count=" + x.txn_count + "  total=" + x.total_amount))' | docker exec -i mongo mongosh --quiet
```

```
--- ta02_account_totals ---
A1001  count=3  total=800.00
A1002  count=3  total=510.00
A1003  count=2  total=150.00
--- ta02_hourly_volume ---
10:00-11:00  ATM  count=2  total=400.00
10:00-11:00  ONLINE  count=2  total=300.00
11:00-12:00  ATM  count=1  total=200.00
11:00-12:00  ONLINE  count=2  total=500.00
```

- The account totals include all 8 transactions, the 12:10 one too: they are updated with every transaction.
- The 12:00–13:00 window (the 12:10 ATM transaction) is not in the output: it is still open.
- The hourly results are the same as those of the SQL version in [04-03](../../04.%20Aggregations/03-tumbling-windows/README.md).

**6. Stop the job**: Flink UI (<http://localhost:8081>) → `ta02-aggregations` → Cancel Job
