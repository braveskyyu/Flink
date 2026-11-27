<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05-03 Tumbling windows：滚动窗口

[⬆ 返回首页](../../README_CN.md) | [05. Aggregations](../README_CN.md)

**场景**：每个渠道每小时的交易笔数和金额。

```
ag03.txn ─► 按渠道、1 小时 TUMBLE 窗口 ─► agg.ag03_hourly_volume（MongoDB，每个渠道每小时一条文档）
```

参考教程：[Tumbling windows](https://developer.confluent.io/confluent-tutorials/tumbling-windows/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/txn.txt](data/txn.txt) | 测试消息，发送到 Kafka topic `ag03.txn` |

## 滚动窗口

长度固定、**互不重叠**的窗口，每条事件只属于一个窗口：

```
|---- 10:00 ~ 11:00 ----|---- 11:00 ~ 12:00 ----|---- 12:00 ~ 13:00 ----|
 10:05 10:20 10:40 10:55  11:10 11:30 11:45        12:10
```

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
SELECT channel, window_start, window_end, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM TABLE(TUMBLE(TABLE txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
GROUP BY channel, window_start, window_end;
```

- **`TABLE(TUMBLE(TABLE txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR))`** 是窗口表值函数，返回 `txn` 的所有行，并多加两列 `window_start` 和 `window_end`。
- **`GROUP BY ..., window_start, window_end`** 按窗口聚合。
- 每个窗口只输出**一次**，在 watermark 超过 `window_end` 时；之后它的状态会被清理，再来的迟到事件会被忽略。

## 运行（PowerShell，在 examples 目录执行）

**1. 先建 1 个分区的输入 topic**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ag03.txn --partitions 1
```

**2. 发测试数据**（最后一条 12:10 的事件把 watermark 推过 12:00）

```powershell
docker exec kcat kcat -b broker:9092 -t ag03.txn -P -l "/examples/05. Aggregations/03-tumbling-windows/data/txn.txt"
```

**3. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/03-tumbling-windows/job.sql"
```

**4. 看结果**

```powershell
'db.getSiblingDB("agg").ag03_hourly_volume.find().sort({window_start:1, channel:1}).forEach(x => print(x.window_start.toISOString().substr(11,5)+"-"+x.window_end.toISOString().substr(11,5)+"  "+x.channel+"  count="+x.txn_count+"  total="+x.total_amount))' | docker exec -i mongo mongosh --quiet
```

**5. 停止作业**：Flink UI → `ag03-tumbling-windows` → Cancel Job

## 运行结果

```
10:00-11:00  ATM  count=2  total=400.00
10:00-11:00  ONLINE  count=2  total=300.00
11:00-12:00  ATM  count=1  total=200.00
11:00-12:00  ONLINE  count=2  total=500.00
```

12:00–13:00 这个窗口（12:10 那笔 ATM 交易）没有输出：它还没有关闭。

## 自己试试

- 让 12 点的窗口关闭：在 Kafka UI 里往 `ag03.txn` 发一条 `{"txn_id":"T09","channel":"ATM","amount":1.00,"event_time":"2026-11-26 13:05:00"}`。
- 把窗口长度改成 `INTERVAL '30' MINUTE`，先预测结果，再实际运行验证。
