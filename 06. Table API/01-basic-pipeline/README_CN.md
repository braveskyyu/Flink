<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 06-01 用 Table API 写基础管道

[⬆ 返回首页](../../README_CN.md) | [06. Table API](../README_CN.md)

**场景**：大额交易（1,000 及以上）从 Kafka 写到 MongoDB，渠道转成大写，再加一个金额档次（10,000 及以上是 `HIGH`，其余是 `MEDIUM`）。同样的作业可以用 SQL 写（[01-01](../../01.%20Kafka%20to%20MongoDB/01-basic-pipeline/README_CN.md)、[02-04](../../02.%20Routing%20%26%20Filtering/04-filter/README_CN.md)），这里全部用 Java 写。

```
ta01.txn ─► filter amount >= 1000 ─► select + upperCase + ifThenElse ─► tapi.ta01_large_txn
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [BasicPipeline.java](BasicPipeline.java) | Java 程序 |
| [data/txn.txt](data/txn.txt) | 6 笔测试交易，发送到 Kafka topic `ta01.txn` |

## 关键代码（完整版见 [BasicPipeline.java](BasicPipeline.java)）

**(1) 入口**

```java
TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
tEnv.getConfig().set("pipeline.name", "ta01-basic-pipeline");
```

每个 Table API 程序都从一个 `TableEnvironment` 开始。SQL 里用 `SET` 设置的参数，在这里放到 `getConfig()` 里。

**(2) 和 (3) 用 Java 定义表**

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

等同于：

```sql
CREATE TEMPORARY TABLE txn (
  txn_id STRING, acct_no STRING, channel STRING, amount DECIMAL(17, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'ta01.txn',
  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ta01',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);
```

选项就是 SQL 里的那些字符串。MongoDB sink 也是这样定义的，用 `.primaryKey("txn_id")` 对应 `PRIMARY KEY (txn_id) NOT ENFORCED`。主键列不能为空，所以声明成 `DataTypes.STRING().notNull()`。

**(4) 查询**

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

`$("amount")` 表示引用一列；`$` 和 `ifThenElse` 来自 `import static org.apache.flink.table.api.Expressions.*`。

**(5) 提交**

```java
largeTxn.executeInsert("large_txn");
```

等同于 `INSERT INTO large_txn SELECT ...`：作业提交到集群后 `main` 就结束了，作业继续运行。

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

**1. 编译 jar**，如果还没编译过（[详细说明](../README_CN.md#编译-jar只需一次)）

```powershell
docker build --output "type=local,dest=06. Table API/target" "06. Table API"
```

**2. 发送测试数据**

```powershell
docker exec kcat kcat -b broker:9092 -t ta01.txn -P -l "/examples/06. Table API/01-basic-pipeline/data/txn.txt"
```

**3. 提交程序**

```powershell
docker compose run --rm sql-client bin/flink run -d -c com.example.tableapi.BasicPipeline "/examples/06. Table API/target/table-api-examples.jar"
```

```
Job has been submitted with JobID 35cca6f80853d071de491da687b33aca
```

**4. 查看结果**

```powershell
'db.getSiblingDB("tapi").ta01_large_txn.find().sort({_id:1}).forEach(x => print(x._id + "  " + x.acct_no + "  " + x.channel + "  amount=" + x.amount + "  band=" + x.amount_band))' | docker exec -i mongo mongosh --quiet
```

```
T02  A1002  ONLINE  amount=1500.00  band=MEDIUM
T03  A1001  BRANCH  amount=25000.00  band=HIGH
T05  A1002  ONLINE  amount=12000.00  band=HIGH
T06  A1004  BRANCH  amount=1000.00  band=MEDIUM
```

T01（200.00）和 T04（800.00）被过滤掉了。T06（正好 1,000.00）保留下来，因为条件是 `>=`。

**5. 停止作业**：Flink UI（<http://localhost:8081>）→ `ta01-basic-pipeline` → Cancel Job
