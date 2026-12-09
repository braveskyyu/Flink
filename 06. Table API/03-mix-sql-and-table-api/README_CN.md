<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 06-03 混用 SQL 和 Table API

[⬆ 返回首页](../../README_CN.md) | [06. Table API](../README_CN.md)

**场景**：客户数据发给下游系统之前，先去掉员工记录，再把账号脱敏，和 [03-06](../../03.%20Manipulating%20%26%20Enriching/06-udf/README_CN.md) 一样。另一个输出按客户分群统计人数。一个 Java 程序里，SQL 最简单的地方用 SQL，Java 更方便的地方用 Table API，数据在两者之间双向传递。脱敏函数就是同一个文件里的一个 Java 类。

```
ta03.customer ─► SQL：WHERE segment IN (...) ─► Table API：账号脱敏 ─┬──────────────────────────► tapi.ta03_customer_masked
                                                                    └─► SQL：GROUP BY segment ─► tapi.ta03_segment_count
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [MixSqlAndTableApi.java](MixSqlAndTableApi.java) | Java 程序，包括 `MaskAccount` 函数 |
| [data/customer.txt](data/customer.txt) | 5 个测试客户，发送到 Kafka topic `ta03.customer` |

## 关键代码（完整版见 [MixSqlAndTableApi.java](MixSqlAndTableApi.java)）

**(1) 用 SQL DDL 建表**

```java
tEnv.executeSql(
        "CREATE TEMPORARY TABLE customer (" +
        "  customer_id STRING, name STRING, acct_no STRING, segment STRING" +
        ") WITH (" +
        "  'connector' = 'kafka', 'topic' = 'ta03.customer', ...)");
```

`executeSql` 可以执行任何 SQL 语句。定义表的时候，它往往比 `TableDescriptor`（[06-01](../01-basic-pipeline/README_CN.md)）更好读；两种写法得到的表是一样的。

**(2) SQL → Table**

```java
Table retail = tEnv.sqlQuery(
        "SELECT customer_id, name, acct_no, segment FROM customer WHERE segment IN ('RETAIL', 'PRIORITY')");
```

`sqlQuery` 把 SQL 查询的结果作为一个 `Table` 对象返回，下一步就可以接着用 Java 写。

**(3) 直接调用 Java 函数**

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

`call(MaskAccount.class, ...)` 不用注册就能使用这个函数。在 SQL 里，同样的函数需要单独打一个 jar，再 `CREATE FUNCTION`（[03-06](../../03.%20Manipulating%20%26%20Enriching/06-udf/README_CN.md)）；这里它只是程序里的一个类，编译进同一个 jar。

**(4) Table → SQL**

```java
tEnv.createTemporaryView("masked_view", masked);
Table segmentCount = tEnv.sqlQuery(
        "SELECT segment, COUNT(*) AS customers FROM masked_view GROUP BY segment");
```

`createTemporaryView` 给一个 `Table` 起个名字，SQL 就能像用普通表一样用它。然后两个输出用 `StatementSet` 作为一个作业提交，和 [06-02](../02-aggregations/README_CN.md) 一样。

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

**1. 编译 jar**，如果还没编译过（[详细说明](../README_CN.md#编译-jar只需一次)）

```powershell
docker build --output "type=local,dest=06. Table API/target" "06. Table API"
```

**2. 发送测试数据**

```powershell
docker exec kcat kcat -b broker:9092 -t ta03.customer -P -l "/examples/06. Table API/03-mix-sql-and-table-api/data/customer.txt"
```

**3. 提交程序**

```powershell
docker compose run --rm sql-client bin/flink run -d -c com.example.tableapi.MixSqlAndTableApi "/examples/06. Table API/target/table-api-examples.jar"
```

**4. 查看结果**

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

C1004（分群是 `STAFF`）在第 (2) 步被 SQL 过滤掉了，所以两个输出里都没有它。

**5. 停止作业**：Flink UI（<http://localhost:8081>）→ `ta03-mix-sql-and-table-api` → Cancel Job
