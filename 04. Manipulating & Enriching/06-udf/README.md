<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 04-06 UDF: your own function in Flink SQL

[⬆ Examples home](../../README.md) | [04. Manipulating & Enriching](../README.md)

**Scenario**: before customer data goes to a downstream system, account and mobile numbers must be masked so only the last few digits remain. There is no built-in function for exactly that, so we write one in Java.

```
me06.customer ─► mask_account(acct_no, 4), mask_account(mobile, 3) ─► me.me06_customer_masked (MongoDB, primary key customer_id)
```

Reference: [UDFs in Confluent Cloud](https://developer.confluent.io/confluent-tutorials/vscode-udfs/). That tutorial deploys to Confluent Cloud; here the same idea runs on the local Flink cluster.

## Files

| File | Purpose |
|---|---|
| [udf/src/com/example/udf/MaskAccount.java](udf/src/com/example/udf/MaskAccount.java) | The UDF |
| [udf/Dockerfile](udf/Dockerfile) | Compiles the UDF into `udf/target/mask-udf.jar`, no local Java or Maven needed |
| [job.sql](job.sql) | Loads the jar, registers the function and uses it |
| [data/customer.txt](data/customer.txt) | Test messages, sent to Kafka topic `me06.customer` |

## The UDF

```java
public class MaskAccount extends ScalarFunction {
    public String eval(String value, Integer visible) { ... }
}
```

- A **scalar** UDF extends `ScalarFunction`: one value in, one value out per row.
- Flink calls the public method named **`eval`**. Its parameter and return types become the SQL signature: `mask_account(STRING, INT) → STRING`.
- It returns NULL for NULL input and leaves values shorter than the visible length unchanged.

## Key SQL (full version in [job.sql](job.sql))

```sql
ADD JAR '/examples/04. Manipulating & Enriching/06-udf/udf/target/mask-udf.jar';
CREATE TEMPORARY FUNCTION mask_account AS 'com.example.udf.MaskAccount';
...
mask_account(acct_no, 4) AS acct_no_masked,
mask_account(mobile, 3)  AS mobile_masked
```

- `ADD JAR` makes the class available to the SQL client, and the jar is shipped to the cluster with the job.
- `CREATE TEMPORARY FUNCTION name AS 'class'` registers the function for this session.
- After that it is used like any built-in function.

## Run (PowerShell, from the examples folder)

**1. Build the UDF jar** (once; downloads the `eclipse-temurin:11-jdk` image the first time)

```powershell
docker build --output "type=local,dest=04. Manipulating & Enriching/06-udf/udf/target" "04. Manipulating & Enriching/06-udf/udf"
```

This creates `04. Manipulating & Enriching/06-udf/udf/target/mask-udf.jar`. The build compiles against the jars in the `flink-sql-examples/flink` image, so run `docker compose up -d --build` first.

**2. Send the sample data**

```powershell
docker exec kcat kcat -b broker:9092 -t me06.customer -P -l "/examples/04. Manipulating & Enriching/06-udf/data/customer.txt"
```

**3. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Manipulating & Enriching/06-udf/job.sql"
```

**4. Check the result**

```powershell
'db.getSiblingDB("me").me06_customer_masked.find().sort({_id:1}).forEach(x => print(x._id+"  "+x.name+"  acct="+x.acct_no_masked+"  mobile="+x.mobile_masked))' | docker exec -i mongo mongosh --quiet
```

**5. Stop the job**: Flink UI → `me06-udf` → Cancel Job

## Result

```
C1001  Tan Ah Kow  acct=******4567  mobile=********567
C1002  Siti Aminah  acct=******6543  mobile=********432
C1003  Raj Kumar  acct=AB  mobile=null
```

- C1003's account `AB` is shorter than 4 characters, so it is unchanged; its mobile is NULL, so the result is NULL.

## Try it yourself

- Change the masking character to `X`, rebuild the jar (step 1), cancel the job and submit it again.
- Add a second `eval(String value)` method that keeps 4 characters by default, so `mask_account(acct_no)` also works.
