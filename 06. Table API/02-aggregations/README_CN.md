<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 06-02 用 Table API 做聚合

[⬆ 返回首页](../../README_CN.md) | [06. Table API](../README_CN.md)

**场景**：从同一个交易流里，同时算出每个账户的累计笔数和金额（和 [04-01](../../04.%20Aggregations/01-count-by-key/README_CN.md) 一样）以及每个渠道每小时的合计（和 [04-03](../../04.%20Aggregations/03-tumbling-windows/README_CN.md) 一样），放在一个作业里，只读一次 Kafka。

```
                 ┌─► groupBy acct_no            ─► tapi.ta02_account_totals（每笔交易都更新）
ta02.txn ─► Java ┤
                 └─► 按渠道、1 小时 Tumble 窗口  ─► tapi.ta02_hourly_volume（一个小时结束后写入）
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [Aggregations.java](Aggregations.java) | Java 程序 |
| [data/txn.txt](data/txn.txt) | 10:05 到 12:10 之间的 8 笔测试交易，发送到 Kafka topic `ta02.txn` |

## 关键代码（完整版见 [Aggregations.java](Aggregations.java)）

**(1) 在 schema 里定义事件时间和 watermark**

```java
.column("event_time", DataTypes.TIMESTAMP(3))
.watermark("event_time", "event_time - INTERVAL '5' SECOND")
```

等同于 `CREATE TABLE` 里的 `WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND`。watermark 表达式写成 SQL 字符串。

**(2) 每个账户的累计**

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

**(3) 每个渠道每小时的合计**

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

- `Tumble.over(lit(1).hours()).on($("event_time")).as("w")`：按 `event_time` 划分的 1 小时滚动窗口，命名为 `w`。
- `.groupBy($("channel"), $("w"))`：每个渠道、每个窗口一条结果。
- `$("w").start()` / `$("w").end()`：窗口的起止时间，相当于 SQL 里的 `window_start` / `window_end`。

和 SQL 一样，watermark 超过窗口结束时间时，窗口结果写入一次。

**(4) 两个输出，一个作业**

```java
StatementSet statements = tEnv.createStatementSet();
statements.add(accountTotals.insertInto("account_totals"));
statements.add(hourlyVolume.insertInto("hourly_volume"));
statements.execute();
```

等同于 `EXECUTE STATEMENT SET BEGIN INSERT ...; INSERT ...; END;`。如果改成调用两次 `executeInsert`，会提交两个独立的作业，各自读一遍 topic。

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

**1. 编译 jar**，如果还没编译过（[详细说明](../README_CN.md#编译-jar只需一次)）

```powershell
docker build --output "type=local,dest=06. Table API/target" "06. Table API"
```

**2. 创建 1 个分区的输入 topic**（为什么窗口在这里需要 1 个分区，见 [04. Aggregations](../../04.%20Aggregations/README_CN.md)）

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ta02.txn --partitions 1
```

**3. 发送测试数据**（最后一笔 12:10 的交易把 watermark 推过 12:00）

```powershell
docker exec kcat kcat -b broker:9092 -t ta02.txn -P -l "/examples/06. Table API/02-aggregations/data/txn.txt"
```

**4. 提交程序**

```powershell
docker compose run --rm sql-client bin/flink run -d -c com.example.tableapi.Aggregations "/examples/06. Table API/target/table-api-examples.jar"
```

**5. 查看结果**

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

- 账户累计包含全部 8 笔交易，12:10 那笔也算在内：每来一笔交易都会更新。
- 12:00–13:00 的窗口（12:10 的 ATM 交易）不在输出里：它还没结束。
- 每小时的结果和 [04-03](../../04.%20Aggregations/03-tumbling-windows/README_CN.md) 的 SQL 版本一样。

**6. 停止作业**：Flink UI（<http://localhost:8081>）→ `ta02-aggregations` → Cancel Job
