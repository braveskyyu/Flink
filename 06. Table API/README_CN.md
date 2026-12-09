<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 06. Table API

[⬆ 返回首页](../README_CN.md)

和前面几节 SQL 例子同类的作业，改用 **Java** 和 Flink 的 **Table API** 来写。每个 case 在前面的章节里都有对应的 SQL 版本，可以逐行对比。SQL 和 Table API 共用同一个优化器：同一个查询，不管用哪种写法，运行起来都是同一个作业。

```
测试数据 ─(kcat)─► Kafka topic ─► Java 程序（Table API）─► MongoDB（数据库 tapi）
```

## 3 个 case

| # | 文件夹 | 内容 | Java 类 | 对应的 SQL 例子 |
|---|---|---|---|---|
| 1 | [01-basic-pipeline](01-basic-pipeline/README_CN.md) | 用 Java 定义表（`TableDescriptor`）、`filter`、`select`、`ifThenElse` | `BasicPipeline` | [01-01](../01.%20Kafka%20to%20MongoDB/01-basic-pipeline/README_CN.md)、[02-04](../02.%20Routing%20%26%20Filtering/04-filter/README_CN.md) |
| 2 | [02-aggregations](02-aggregations/README_CN.md) | `groupBy` 累计、1 小时 `Tumble` 窗口、一个作业两个输出（`StatementSet`） | `Aggregations` | [04-01](../04.%20Aggregations/01-count-by-key/README_CN.md)、[04-03](../04.%20Aggregations/03-tumbling-windows/README_CN.md) |
| 3 | [03-mix-sql-and-table-api](03-mix-sql-and-table-api/README_CN.md) | 一个程序里混用 SQL 和 Table API，两个方向都有；同一个文件里的 Java 函数 | `MixSqlAndTableApi` | [03-06](../03.%20Manipulating%20%26%20Enriching/06-udf/README_CN.md) |

## SQL 和 Table API 对照

| Flink SQL | Table API（Java） |
|---|---|
| `SET 'pipeline.name' = '...';` | `tEnv.getConfig().set("pipeline.name", "...");` |
| `CREATE TABLE t (...) WITH ('connector' = 'kafka', ...)` | `tEnv.createTemporaryTable("t", TableDescriptor.forConnector("kafka")...build())`，或者 `tEnv.executeSql("CREATE TABLE ...")` |
| `FROM t` | `tEnv.from("t")` |
| `WHERE amount >= 1000` | `.filter($("amount").isGreaterOrEqual(1000))` |
| `SELECT a, UPPER(b) AS b` | `.select($("a"), $("b").upperCase().as("b"))` |
| `CASE WHEN c THEN x ELSE y END` | `ifThenElse(c, x, y)` |
| `GROUP BY a`，配合 `COUNT(*)`、`SUM(x)` | `.groupBy($("a")).select($("a"), $("x").count(), $("x").sum())` |
| `TUMBLE(TABLE t, DESCRIPTOR(ts), INTERVAL '1' HOUR)` | `.window(Tumble.over(lit(1).hours()).on($("ts")).as("w"))` |
| `INSERT INTO s SELECT ...` | `table.executeInsert("s")` |
| `EXECUTE STATEMENT SET BEGIN ... END;` | `tEnv.createStatementSet()`、`add(table.insertInto("s"))`、`execute()` |

为什么用 Java 而不是 SQL 来写作业：

- **用代码生成**：列、过滤条件、目标表可以来自配置或者循环，不用一条条手写。
- **Java 函数不用单独打 jar**：同一个程序里的函数类可以直接调用（[06-03](03-mix-sql-and-table-api/README_CN.md)）。
- **作为 Java 应用的一部分**：和其他 Java 代码一样编译、做版本管理、写单元测试、做代码评审；方法名写错，IDE 里就能看到编译错误。
- **可以随意混用**：任何一步都还可以用 SQL（`sqlQuery`、`executeSql`），一个 Table 也可以注册成视图给 SQL 用。

大多数管道直接用 Flink SQL 更简洁。作业本身是 Java 代码库的一部分，或者需要用代码生成时，Table API 才更合适。

## 前提条件

环境需要已经启动，见首页的[安装](../README_CN.md#安装)。所有命令都在 **Windows PowerShell**（不是 cmd）里执行，位置是 **examples 目录**（包含 `docker-compose.yml` 的那个目录）。

## 编译 jar（只需一次）

三个程序编译到同一个 jar 里。本地不需要安装 Java 或 Maven：编译在 Docker 里进行，用的是 `flink-sql-examples/flink` 镜像里的 Flink jar（所以要先执行 `docker compose up -d --build`）。

```powershell
docker build --output "type=local,dest=06. Table API/target" "06. Table API"
```

这会生成 `06. Table API/target/table-api-examples.jar`（大约 8 KB）。Table API 以及 Kafka、MongoDB connector 都不在这个 jar 里：Flink 集群的 `/opt/flink/lib` 里已经有了。修改 `.java` 文件后要重新编译。

编译过程定义在 [Dockerfile](Dockerfile) 里：用 `javac` 编译这个文件夹下所有的 `.java` 文件，再把 class 打包成 jar。

## 运行一个 case

每个 case 的步骤都一样，具体命令见各个 case 的 README。

**(1) 发送测试数据**：用 kcat，和 SQL 章节一样。

**(2) 提交程序**：用 `flink run`，`-c` 指定从哪个类开始运行：

```powershell
docker compose run --rm sql-client bin/flink run -d -c com.example.tableapi.BasicPipeline "/examples/06. Table API/target/table-api-examples.jar"
```

```
Job has been submitted with JobID 35cca6f80853d071de491da687b33aca
```

- 这里的 `sql-client` 只是当作一个容器来用：里面有 Flink 命令行工具，examples 目录挂载在 `/examples`。
- `-d`（detached）：作业一提交就返回，作业继续在集群上运行。
- `-c`：带 `main` 方法的类。

**(3) 查看结果**：MongoDB 的 `tapi` 数据库。

**(4) 停止作业**：Flink UI（<http://localhost:8081>）→ **Cancel Job**。

> ⚠️ Flink 集群有 **3 个 slot**，每个运行中的作业占用一个。不再需要的作业要取消掉。

## 输出：MongoDB 数据库 `tapi`

| case | Topic | 集合 | 主键（= 文档的 `_id`） |
|---|---|---|---|
| 01 | `ta01.txn` | `ta01_large_txn` | `txn_id` |
| 02 | `ta02.txn`（1 个分区） | `ta02_account_totals`、`ta02_hourly_volume` | `acct_no`；`(channel, window_start)` |
| 03 | `ta03.customer` | `ta03_customer_masked`、`ta03_segment_count` | `customer_id`；`segment` |

## 重新运行一个 case（清空数据）

先停掉作业，再删掉这个 case 的 topic 和集合（把 `ta01` 换成对应的 case 编号）：

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | Select-String '^ta01\.' | ForEach-Object { docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $_.Line --if-exists }
```

```powershell
'db.getSiblingDB("tapi").getCollectionNames().filter(n => n.startsWith("ta01")).forEach(n => db.getSiblingDB("tapi")[n].drop())' | docker exec -i mongo mongosh --quiet
```

## 延伸阅读

- [Table API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/tableapi/)（Flink 1.20 文档：所有操作，有 Java、Scala、Python 三种写法）
- [Table API & SQL 概览](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/overview/)（SQL 和 Table API 共通的概念）
