<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 03. Manipulating & Enriching Streams（流的加工与丰富）

[⬆ 返回首页](../README_CN.md)

用 Flink SQL 对数据流做转换和丰富：排序、时间格式转换、取同一个 key 的上一条事件、Map、数组，以及自定义函数（UDF）。6 个 case 都使用银行场景的数据。

```
测试数据 ─(kcat)─► Kafka topic ─► Flink SQL 作业 ─► MongoDB（数据库 me）
```

## 6 个 case

| # | 文件夹 | 学什么 | 银行场景 | 关键 SQL |
|---|---|---|---|---|
| 1 | [01-sort-events](01-sort-events/README_CN.md) | 事件排序 | 把乱序到达的交易按事件时间重新排好 | `ORDER BY event_time` |
| 2 | [02-handle-timestamps](02-handle-timestamps/README_CN.md) | 时间处理 | 转换 epoch 毫秒和 AS400 的 `CYYMMDD` 日期 | `TO_TIMESTAMP_LTZ`、`TO_TIMESTAMP`、`CONVERT_TZ`、`DATE_FORMAT` |
| 3 | [03-fetch-prior-events](03-fetch-prior-events/README_CN.md) | 取同一个 key 的上一条事件 | 每次余额变化都和上一次比较 | `LAG(...) OVER (PARTITION BY ... ORDER BY ...)` |
| 4 | [04-handle-maps](04-handle-maps/README_CN.md) | Map 处理 | 带自由格式属性的刷卡交易 | `MAP<STRING, STRING>`、`attrs['key']`、`MAP_KEYS` |
| 5 | [05-expand-arrays](05-expand-arrays/README_CN.md) | 数组展开成多行 | 每笔贷款分期（tranche）一条文档 | `CROSS JOIN UNNEST` |
| 6 | [06-udf](06-udf/README_CN.md) | 自定义函数 | 用 Java UDF 遮盖账号和手机号 | `ADD JAR`、`CREATE TEMPORARY FUNCTION` |

**建议顺序**：4 → 5 → 2 → 3 → 1 → 6。
4、5、2 不需要等时间推进；3 和 1 用到 watermark；6 多一个编译 Java 的步骤。

## 开始之前

环境需要已经启动，见示例首页的[安装](../README_CN.md#安装)一节。所有命令都在 **Windows PowerShell**（不是 cmd）里执行，位置是 **examples 目录**（包含 `docker-compose.yml` 的那个目录）。

## 输出

| case | 输出 | 主键（= 文档的 `_id`） |
|---|---|---|
| 01 | Kafka topic `me01.txn-sorted`（排好序的流；集合本身没有顺序） | — |
| 02 | MongoDB `me.me02_txn_times` | `txn_id` |
| 03 | MongoDB `me.me03_balance_change` | `update_id` |
| 04 | MongoDB `me.me04_txn_flat` | `txn_id` |
| 05 | MongoDB `me.me05_tranche` | `(loan_no, tranche_no)` |
| 06 | MongoDB `me.me06_customer_masked` | `customer_id` |

MongoDB 的结果可以在 Compass 里看（`mongodb://localhost:27017` → 数据库 `me`），也可以用每个 case README 里的 `mongosh` 命令查看。

## 每个 case 都是同样的 4 步

**① 往 Kafka 发测试数据**：kcat 从 `/examples`（examples 目录挂载在这里）读取数据文件。

```powershell
docker exec kcat kcat -b broker:9092 -t me04.txn -P -l "/examples/03. Manipulating & Enriching/04-handle-maps/data/txn.txt"
```

**② 提交 Flink SQL 作业**：

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Manipulating & Enriching/04-handle-maps/job.sql"
```

**③ 看结果**：用 case README 里的命令，或者在 Compass 里看。

**④ 停止作业**：在 Flink UI（<http://localhost:8081>）里点进作业，再点 **Cancel Job**。

> ⚠️ Flink 集群只有 **3 个 slot**，每个运行中的作业占 1 个。不用的作业要 Cancel 掉。

## 用到事件时间的 case（1、3）要先建 1 个分区的 topic

case README 里有对应的命令，例如：

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic me03.balance --partitions 1
```

测试数据很少时，默认 3 个分区里有的会一直是空的，空分区会拖住 watermark（详细说明见 [02. Routing & Filtering](../02.%20Routing%20%26%20Filtering/README_CN.md)）。

## 重新跑一遍（清空数据）

先停掉作业，再删除这个 case 的 topic 和集合（把 `me04` 换成对应的 case 编号）：

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | Select-String '^me04\.' | ForEach-Object { docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $_.Line --if-exists }
```

```powershell
'db.getSiblingDB("me").getCollectionNames().filter(n => n.startsWith("me04")).forEach(n => db.getSiblingDB("me")[n].drop())' | docker exec -i mongo mongosh --quiet
```
