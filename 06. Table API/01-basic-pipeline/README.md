<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 06-01 Basic pipeline with the Table API

[⬆ Examples home](../../README.md) | [06. Table API](../README.md)

**Scenario**: large transactions (1,000 or more) go from Kafka to MongoDB, with the channel in upper case and an amount band (`HIGH` from 10,000, otherwise `MEDIUM`). The same job could be written in SQL ([01-01](../../01.%20Kafka%20to%20MongoDB/01-basic-pipeline/README.md), [02-04](../../02.%20Routing%20%26%20Filtering/04-filter/README.md)); here every part of it is Java.

```
ta01.txn ─► filter amount >= 1000 ─► select + upperCase + ifThenElse ─► tapi.ta01_large_txn
```

## Files

| File | Purpose |
|---|---|
| [BasicPipeline.java](BasicPipeline.java) | The Java program |
| [data/txn.txt](data/txn.txt) | 6 test transactions, sent to Kafka topic `ta01.txn` |

## Key code (full version in [BasicPipeline.java](BasicPipeline.java))

**(1) The entry point**

```java
TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
tEnv.getConfig().set("pipeline.name", "ta01-basic-pipeline");
```

Every Table API program starts with a `TableEnvironment`. Settings that SQL sets with `SET` go into `getConfig()`.

**(2) and (3) Tables defined in Java**

```java
tEnv.createTemporaryTable("txn", TableDescriptor.forConnector("kafka")
        .schema(Schema.newBuilder()
                .column("txn_id", DataTypes.STRING())
                .column("acct_no", DataTypes.STRING())
                .column("channel", DataTypes.STRING())
                .column("amount", DataTypes.DECIMAL(17, 2))
                .build())
        .option("topic", "ta01.txn")
        .option("properties.bootstrap.servers", "broker:9092")
        .option("properties.group.id", "ta01")
        .option("scan.startup.mode", "earliest-offset")
        .format("json")
        .build());
```

This is the same as:

```sql
CREATE TEMPORARY TABLE txn (
  txn_id STRING, acct_no STRING, channel STRING, amount DECIMAL(17, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'ta01.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ta01',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);
```

The options are the same strings as in SQL. The MongoDB sink is built the same way, with `.primaryKey("txn_id")` for `PRIMARY KEY (txn_id) NOT ENFORCED`. A primary key column must not be null, so it is declared as `DataTypes.STRING().notNull()`.

**(4) The query**

```java
Table largeTxn = tEnv.from("txn")
        .filter($("amount").isGreaterOrEqual(1000))
        .select(
                $("txn_id"),
                $("acct_no"),
                $("channel").upperCase().as("channel"),
                $("amount"),
                ifThenElse($("amount").isGreaterOrEqual(10000), "HIGH", "MEDIUM").as("amount_band"));
```

| Table API | SQL |
|---|---|
| `tEnv.from("txn")` | `FROM txn` |
| `.filter($("amount").isGreaterOrEqual(1000))` | `WHERE amount >= 1000` |
| `$("channel").upperCase().as("channel")` | `UPPER(channel) AS channel` |
| `ifThenElse(cond, "HIGH", "MEDIUM")` | `CASE WHEN cond THEN 'HIGH' ELSE 'MEDIUM' END` |

`$("amount")` refers to a column; `$` and `ifThenElse` come from `import static org.apache.flink.table.api.Expressions.*`.

**(5) Submit**

```java
largeTxn.executeInsert("large_txn");
```

The same as `INSERT INTO large_txn SELECT ...`: the job is submitted to the cluster and `main` ends; the job keeps running.

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

**1. Build the jar**, if not done yet ([details](../README.md#build-the-jar-once))

```powershell
docker build --output "type=local,dest=06. Table API/target" "06. Table API"
```

**2. Send the sample data**

```powershell
docker exec kcat kcat -b broker:9092 -t ta01.txn -P -l "/examples/06. Table API/01-basic-pipeline/data/txn.txt"
```

**3. Submit the program**

```powershell
docker compose run --rm sql-client bin/flink run -d -c com.example.tableapi.BasicPipeline "/examples/06. Table API/target/table-api-examples.jar"
```

```
Job has been submitted with JobID 35cca6f80853d071de491da687b33aca
```

**4. Check the result**

```powershell
'db.getSiblingDB("tapi").ta01_large_txn.find().sort({_id:1}).forEach(x => print(x._id + "  " + x.acct_no + "  " + x.channel + "  amount=" + x.amount + "  band=" + x.amount_band))' | docker exec -i mongo mongosh --quiet
```

```
T02  A1002  ONLINE  amount=1500.00  band=MEDIUM
T03  A1001  BRANCH  amount=25000.00  band=HIGH
T05  A1002  ONLINE  amount=12000.00  band=HIGH
T06  A1004  BRANCH  amount=1000.00  band=MEDIUM
```

T01 (200.00) and T04 (800.00) are filtered out. T06 (exactly 1,000.00) is kept, because the filter is `>=`.

**5. Stop the job**: Flink UI (<http://localhost:8081>) → `ta01-basic-pipeline` → Cancel Job
