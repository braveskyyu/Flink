<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 06-03 Mixing SQL and the Table API

[⬆ Examples home](../../README.md) | [06. Table API](../README.md)

**Scenario**: before customer data goes to a downstream system, staff records are removed and account numbers are masked, as in [03-06](../../03.%20Manipulating%20%26%20Enriching/06-udf/README.md). A second output counts the customers per segment. One Java program uses SQL where SQL is simplest and the Table API where Java helps, and passes data between the two in both directions. The masking function is a Java class in the same file.

```
ta03.customer ─► SQL: WHERE segment IN (...) ─► Table API: mask acct_no ─┬─────────────────────────────► tapi.ta03_customer_masked
                                                                         └─► SQL: GROUP BY segment ────► tapi.ta03_segment_count
```

## Files

| File | Purpose |
|---|---|
| [MixSqlAndTableApi.java](MixSqlAndTableApi.java) | The Java program, including the `MaskAccount` function |
| [data/customer.txt](data/customer.txt) | 5 test customers, sent to Kafka topic `ta03.customer` |

## Key code (full version in [MixSqlAndTableApi.java](MixSqlAndTableApi.java))

**(1) Tables created with SQL DDL**

```java
tEnv.executeSql(
        "CREATE TEMPORARY TABLE customer (" +
        "  customer_id STRING, name STRING, acct_no STRING, segment STRING" +
        ") WITH (" +
        "  'connector' = 'kafka', 'topic' = 'ta03.customer', ...)");
```

`executeSql` runs any SQL statement. For table definitions it is often easier to read than `TableDescriptor` ([06-01](../01-basic-pipeline/README.md)); both give the same table.

**(2) SQL → Table**

```java
Table retail = tEnv.sqlQuery(
        "SELECT customer_id, name, acct_no, segment FROM customer WHERE segment IN ('RETAIL', 'PRIORITY')");
```

`sqlQuery` returns the result of a SQL query as a `Table` object, so the next step can continue in Java.

**(3) A Java function, called directly**

```java
public static class MaskAccount extends ScalarFunction {
    public String eval(String value) { ... }       // "1234567890" -> "******7890"
}

Table masked = retail.select(
        $("customer_id"),
        $("name"),
        call(MaskAccount.class, $("acct_no")).as("acct_no_masked"),
        $("segment"));
```

`call(MaskAccount.class, ...)` uses the function without registering it. In SQL the same function needs its own jar and `CREATE FUNCTION` ([03-06](../../03.%20Manipulating%20%26%20Enriching/06-udf/README.md)); here it is just a class in the program, compiled into the same jar.

**(4) Table → SQL**

```java
tEnv.createTemporaryView("masked_view", masked);
Table segmentCount = tEnv.sqlQuery(
        "SELECT segment, COUNT(*) AS customers FROM masked_view GROUP BY segment");
```

`createTemporaryView` gives a `Table` a name, so SQL can use it like any other table. Both outputs are then submitted as one job with a `StatementSet`, as in [06-02](../02-aggregations/README.md).

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

**1. Build the jar**, if not done yet ([details](../README.md#build-the-jar-once))

```powershell
docker build --output "type=local,dest=06. Table API/target" "06. Table API"
```

**2. Send the sample data**

```powershell
docker exec kcat kcat -b broker:9092 -t ta03.customer -P -l "/examples/06. Table API/03-mix-sql-and-table-api/data/customer.txt"
```

**3. Submit the program**

```powershell
docker compose run --rm sql-client bin/flink run -d -c com.example.tableapi.MixSqlAndTableApi "/examples/06. Table API/target/table-api-examples.jar"
```

**4. Check the result**

```powershell
'const d=db.getSiblingDB("tapi"); print("--- ta03_customer_masked ---"); d.ta03_customer_masked.find().sort({_id:1}).forEach(x => print(x._id + "  " + x.name + "  acct=" + x.acct_no_masked + "  " + x.segment)); print("--- ta03_segment_count ---"); d.ta03_segment_count.find().sort({_id:1}).forEach(x => print(x._id + "  customers=" + x.customers))' | docker exec -i mongo mongosh --quiet
```

```
--- ta03_customer_masked ---
C1001  Tan Wei Ming  acct=******7890  RETAIL
C1002  Lim Mei Ling  acct=******8901  PRIORITY
C1003  Ahmad Faizal  acct=******9012  RETAIL
C1005  Chen Xiao Hui  acct=******1234  RETAIL
--- ta03_segment_count ---
PRIORITY  customers=1
RETAIL  customers=3
```

C1004 (segment `STAFF`) is removed by the SQL filter in step (2), so it is in neither output.

**5. Stop the job**: Flink UI (<http://localhost:8081>) → `ta03-mix-sql-and-table-api` → Cancel Job
