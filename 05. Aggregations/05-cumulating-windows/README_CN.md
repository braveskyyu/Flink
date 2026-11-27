<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05-05 Cumulating windows：累积窗口

[⬆ 返回首页](../../README_CN.md) | [05. Aggregations](../README_CN.md)

**场景**：每小时报告一次每张卡当天到目前为止的消费，超过日限额 1,000 时做标记。

```
ag05.card_txn ─► CUMULATE：步长 1 小时，最长 1 天 ─► agg.ag05_daily_spend（MongoDB，每张卡每个小时步一条文档）
```

参考教程：[Cumulating windows](https://developer.confluent.io/confluent-tutorials/cumulating-windows/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/card-txn.txt](data/card-txn.txt) | 测试消息，发送到 Kafka topic `ag05.card_txn` |

## 累积窗口

同一周期内的所有窗口**起点相同**，终点一步一步往后延伸，直到最大长度：

```
00:00 ──── 10:00         到 10:00 为止的消费
00:00 ─────── 11:00      到 11:00 为止的消费
00:00 ────────── 12:00   到 12:00 为止的消费
 ...   （直到 00:00 ── 24:00，然后开始新的一天）
```

用 1 天的滚动窗口算日总额，要到午夜才会有结果。累积窗口则每小时给出一次当天的累计值。

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
SELECT card_no, window_start, window_end,
       SUM(amount)        AS spent_so_far,
       SUM(amount) > 1000 AS over_limit
FROM TABLE(CUMULATE(TABLE card_txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR, INTERVAL '1' DAY))
GROUP BY card_no, window_start, window_end;
```

`CUMULATE(TABLE t, DESCRIPTOR(时间列), 步长, 最大长度)`：每个 `[start, end)` 窗口在 watermark 超过它的结束时间时输出。

## 运行（PowerShell，在 examples 目录执行）

**1. 先建 1 个分区的输入 topic**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ag05.card_txn --partitions 1
```

**2. 发测试数据**（CARD-9 在 13:05 的交易只用来推进 watermark）

```powershell
docker exec kcat kcat -b broker:9092 -t ag05.card_txn -P -l "/examples/05. Aggregations/05-cumulating-windows/data/card-txn.txt"
```

**3. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/05-cumulating-windows/job.sql"
```

**4. 看结果**

```powershell
'db.getSiblingDB("agg").ag05_daily_spend.find().sort({card_no:1, window_end:1}).forEach(x => print(x.card_no+"  "+x.window_start.toISOString().substr(11,5)+"-"+x.window_end.toISOString().substr(11,5)+"  spent_so_far="+x.spent_so_far+"  over_limit="+x.over_limit))' | docker exec -i mongo mongosh --quiet
```

**5. 停止作业**：Flink UI → `ag05-cumulating-windows` → Cancel Job

## 运行结果

输入：CARD-1 在 09:15 消费 300、10:20 消费 500、11:05 消费 400；CARD-2 在 10:40 消费 200。

```
CARD-1  00:00-10:00  spent_so_far=300.00  over_limit=false
CARD-1  00:00-11:00  spent_so_far=800.00  over_limit=false
CARD-1  00:00-12:00  spent_so_far=1200.00  over_limit=true
CARD-1  00:00-13:00  spent_so_far=1200.00  over_limit=true
CARD-2  00:00-11:00  spent_so_far=200.00  over_limit=false
CARD-2  00:00-12:00  spent_so_far=200.00  over_limit=false
CARD-2  00:00-13:00  spent_so_far=200.00  over_limit=false
```

- CARD-1 在 11:00–12:00 这一小时超过了限额，12:00 的报告把它标记出来。
- 一张卡当天第一笔交易之前的小时步，不会为它输出（CARD-2 从 11:00 开始）。
- 13:00–14:00 这一步还没有结束。

## 自己试试

- 把步长改成 `INTERVAL '30' MINUTE`，对比结果。
- 加一笔第二天的交易，看累计值是不是从零重新开始。
