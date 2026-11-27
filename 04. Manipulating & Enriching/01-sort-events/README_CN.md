<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 04-01 Sort events：事件排序

[⬆ 返回首页](../../README_CN.md) | [04. Manipulating & Enriching](../README_CN.md)

**场景**：交易到达 Kafka 的顺序是乱的（网络延迟、重试、多个上游系统）。下游需要按交易实际发生的先后顺序处理。

```
me01.txn（到达顺序：T1 T3 T2 T5 T4 T6 T0）─► ORDER BY event_time ─► me01.txn-sorted（T1 T2 T3 T4 T5）
```

输出写到 **Kafka topic**，不写 MongoDB：顺序是“流”的属性，集合里的文档本身没有顺序。

参考教程：[Sort events](https://developer.confluent.io/confluent-tutorials/sorting/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/txn.txt](data/txn.txt) | 测试消息，发送到 Kafka topic `me01.txn` |

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
WATERMARK FOR event_time AS event_time - INTERVAL '10' MINUTE
...
'scan.watermark.emit.strategy' = 'on-event'
...
INSERT INTO txn_sorted
SELECT txn_id, acct_no, amount, event_time
FROM txn
ORDER BY event_time;
```

流上的排序是怎么工作的：

- 流永远不会结束，所以 Flink 没法“把所有数据排序”，只能对**已经确定到齐**的部分排序，到哪里算到齐由 **watermark** 决定。
- 这里的 watermark 是“目前见过的最大事件时间 − 10 分钟”。事件先存在状态里，等 watermark 超过它，再**按事件时间顺序**输出。
- 如果一条事件到达时，watermark 已经超过了它的时间，它就**迟到了**，会被丢弃。
- 在流查询里，`ORDER BY` 必须以**时间属性升序**开头。比如按金额排序是不允许的。
- `'scan.watermark.emit.strategy' = 'on-event'`：每来一条事件就更新一次 watermark。默认是定期更新（每 200 毫秒），测试数据只有几条、一次就读完时，结果可能取决于读取的快慢。

## 运行（PowerShell，在 examples 目录执行）

**1. 先建 1 个分区的输入 topic**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic me01.txn --partitions 1
```

**2. 发测试数据**

```powershell
docker exec kcat kcat -b broker:9092 -t me01.txn -P -l "/examples/04. Manipulating & Enriching/01-sort-events/data/txn.txt"
```

逐条看会发生什么（按到达顺序）。规则只有两条：

- watermark = 目前见过的最大事件时间 − 10 分钟，只往前走，不会后退。
- 一条事件要等 watermark ≥ 它的事件时间时才会输出。每次 watermark 前进，缓存里所有时间 ≤ watermark 的事件都会按事件时间顺序输出。

| 到达 | 交易 | 事件时间 | 目前最大时间 | watermark | 缓存（已排好序） | 输出 |
|---|---|---|---|---|---|---|
| 1 | T1 | 10:00 | 10:00 | 09:50 | T1 | — |
| 2 | T3 | 10:06 | 10:06 | 09:56 | T1, T3 | — |
| 3 | T2 | 10:03 | 10:06 | 09:56（不变：T2 比 10:06 早） | T1, T2, T3 | — |
| 4 | T5 | 10:12 | 10:12 | **10:02** | T2, T3, T5 | **T1**（10:00 ≤ 10:02） |
| 5 | T4 | 10:09 | 10:12 | 10:02（不变） | T2, T3, T4, T5 | — |
| 6 | T6 | 10:30 | 10:30 | **10:20** | T6 | **T2, T3, T4, T5** |
| 7 | T0 | 09:30 | 10:30 | 10:20 | T6 | —（09:30 < 10:20：迟到，被丢弃） |

T6 会一直留在缓存里，直到 watermark 到 10:30，也就是收到 10:40 或更晚的事件。

**3. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Manipulating & Enriching/01-sort-events/job.sql"
```

**4. 看结果**（从头读取输出 topic）

```powershell
docker exec kcat kcat -b broker:9092 -t me01.txn-sorted -C -e -q
```

**5. 停止作业**：Flink UI → `me01-sort-events` → Cancel Job

## 运行结果

```
{"txn_id":"T1","acct_no":"A1001","amount":100,"event_time":"2026-11-26 10:00:00"}
{"txn_id":"T2","acct_no":"A1001","amount":200,"event_time":"2026-11-26 10:03:00"}
{"txn_id":"T3","acct_no":"A1002","amount":300,"event_time":"2026-11-26 10:06:00"}
{"txn_id":"T4","acct_no":"A1002","amount":400,"event_time":"2026-11-26 10:09:00"}
{"txn_id":"T5","acct_no":"A1003","amount":500,"event_time":"2026-11-26 10:12:00"}
```

T1–T5 按事件时间顺序输出。T6 还没输出（watermark 在 10:20），T0 因为迟到被丢弃。

## 自己试试

- 在 Kafka UI 里往 `me01.txn` 发一条 `{"txn_id":"T7","acct_no":"A1001","amount":700,"event_time":"2026-11-26 11:00:00"}`。watermark 会推到 10:50，T6 就会被输出。
- 把 watermark 改成 `- INTERVAL '61' MINUTE` 再跑一次（先按 [04 总览](../README_CN.md) 清空数据）。这次发完 7 条测试数据后**什么都不会输出**：watermark 只到 09:29（10:30 − 61 分钟），比所有交易都早。然后往 `me01.txn` 再发一条 `{"txn_id":"T8","acct_no":"A1001","amount":800,"event_time":"2026-11-26 11:40:00"}`：watermark 推到 10:39，T0–T6 按顺序全部输出，T0 排在最前面，因为这次 T0（09:30）没有迟到。允许的延迟越大，能容忍的迟到越多，但结果要等得越久。
