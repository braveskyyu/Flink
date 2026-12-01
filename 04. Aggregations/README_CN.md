<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 04. Aggregations（聚合）

[⬆ 返回首页](../README_CN.md)

用 Flink SQL 在事件流上做有状态的聚合：持续更新的计数、最小 / 最大值、三种时间窗口、OVER 聚合、Top-N 排名、状态 TTL，以及 watermark 和迟到数据。10 个 case 都使用银行场景的数据。

```
测试数据 ─(kcat)─► Kafka topic ─► Flink SQL 作业 ─► MongoDB（数据库 agg）
```

## 10 个 case

| # | 文件夹 | 学什么 | 银行场景 | 关键 SQL |
|---|---|---|---|---|
| 1 | [01-count-by-key](01-count-by-key/README_CN.md) | 按 key 计数 | 每个账户的交易笔数和总额 | `GROUP BY` + `COUNT(*)` |
| 2 | [02-min-max-by-key](02-min-max-by-key/README_CN.md) | 按 key 取最小 / 最大值 | 每个账户最小和最大的一笔交易 | `MIN` / `MAX` |
| 3 | [03-tumbling-windows](03-tumbling-windows/README_CN.md) | 滚动窗口 | 每个渠道每小时的交易量 | `TUMBLE` |
| 4 | [04-hopping-windows](04-hopping-windows/README_CN.md) | 滑动窗口 | 每 30 分钟算一次卡片过去 1 小时的消费 | `HOP` |
| 5 | [05-cumulating-windows](05-cumulating-windows/README_CN.md) | 累积窗口 | 每小时报一次卡片当天累计消费，对照日限额 | `CUMULATE` |
| 6 | [06-over-aggregations](06-over-aggregations/README_CN.md) | OVER 聚合 | 交易频率检查：每笔交易前 1 小时内的交易 | `OVER (... RANGE BETWEEN ...)` |
| 7 | [07-top-n](07-top-n/README_CN.md) | Top-N | 总消费额前 3 名的商户 | `ROW_NUMBER() ... <= 3` |
| 8 | [08-top-n-per-window](08-top-n-per-window/README_CN.md) | 窗口内 Top-N | 每小时消费额前 2 名的商户 | `TUMBLE` + `ROW_NUMBER` |
| 9 | [09-state-ttl](09-state-ttl/README_CN.md) | 状态 TTL | 一段时间没有交易的账户，让 Flink 忘掉它的状态，以及这样做的代价 | `STATE_TTL` hint / `table.exec.state.ttl` |
| 10 | [10-watermark-late-data](10-watermark-late-data/README_CN.md) | Watermark 和迟到数据 | 按渠道统计每小时交易量，数据有乱序和迟到 | `WATERMARK`、`CURRENT_WATERMARK`、`table.exec.source.idle-timeout` |

## 开始之前

环境需要已经启动，见示例首页的[安装](../README_CN.md#安装)一节。所有命令都在 **Windows PowerShell**（不是 cmd）里执行，位置是 **examples 目录**（包含 `docker-compose.yml` 的那个目录）。

## 两种结果

| | 持续更新的结果（1、2、7、9） | 窗口结果（3、4、5、8、10） |
|---|---|---|
| 什么时候输出 | 每当一条输入改变了结果 | 每个窗口输出一次，在 watermark 超过窗口结束时间时 |
| 之后还会变吗 | 会，原地更新 | 不会，是最终结果 |
| 状态 | 每个 key 一直保存（生产环境要配[状态 TTL](09-state-ttl/README_CN.md)） | 窗口关闭后清理 |
| 需要事件时间吗 | 不需要 | 需要 |

因为结果会按 key 和窗口更新或到达，每个 sink 都定义了主键，以 upsert 方式写入。

## 输出：MongoDB 数据库 `agg`

| case | 集合 | 主键（= 文档的 `_id`） |
|---|---|---|
| 01 | `ag01_txn_count` | `acct_no` |
| 02 | `ag02_txn_min_max` | `acct_no` |
| 03 | `ag03_hourly_volume` | `(channel, window_start)` |
| 04 | `ag04_rolling_spend` | `(card_no, window_start)` |
| 05 | `ag05_daily_spend` | `(card_no, window_start, window_end)` |
| 06 | `ag06_txn_velocity` | `txn_id` |
| 07 | `ag07_top_merchants` | `merchant_rank` |
| 08 | `ag08_hourly_top_merchants` | `(window_start, merchant_rank)` |
| 09 | `ag09_txn_count`、`ag09_txn_count_ttl` | `acct_no` |
| 10 | `ag10_hourly_volume`、`ag10_late_txn` | `(channel, window_start)`、`txn_id` |

窗口时间是 `TIMESTAMP(3)`，在 MongoDB 里显示成 `ISODate('...Z')`，数值就是本地时间，没有换算。

## 每个 case 都是同样的 4 步

**① 往 Kafka 发测试数据**（kcat 从 `/examples` 读取文件）：

```powershell
docker exec kcat kcat -b broker:9092 -t ag01.txn -P -l "/examples/04. Aggregations/01-count-by-key/data/txn.txt"
```

**② 提交 Flink SQL 作业**：

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Aggregations/01-count-by-key/job.sql"
```

**③ 看结果**：用 case README 里的命令，或者在 Compass 里看。

**④ 停止作业**：在 Flink UI（<http://localhost:8081>）里 → **Cancel Job**。

> ⚠️ Flink 集群只有 **3 个 slot**，每个运行中的作业占 1 个。不用的作业要 Cancel 掉。

## 用到事件时间的 case（3、4、5、6、8）要先建 1 个分区的 topic

case README 里有对应的命令。（case 10 故意用 2 个分区，用来说明空分区对 watermark 的影响。）每个数据文件的最后还有一条时间更晚的“推进”事件，它唯一的作用是把 watermark 往前推，让前面的窗口关闭（case 3、4、5、8），或者让前面的事件被处理（case 6）。这条推进事件自己永远不会被处理，因为后面没有更晚的事件把 watermark 推过它。

## 重新跑一遍（清空数据）

先停掉作业，再删除这个 case 的 topic 和集合（把 `ag03` 换成对应的 case 编号）：

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | Select-String '^ag03\.' | ForEach-Object { docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $_.Line --if-exists }
```

```powershell
'db.getSiblingDB("agg").getCollectionNames().filter(n => n.startsWith("ag03")).forEach(n => db.getSiblingDB("agg")[n].drop())' | docker exec -i mongo mongosh --quiet
```
