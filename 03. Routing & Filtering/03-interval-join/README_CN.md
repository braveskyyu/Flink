<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 03-03 Interval Join：两条流按时间区间关联

[⬆ 返回首页](../../README_CN.md) | [03. Routing & Filtering](../README_CN.md)

**场景**：贷款放款分两步，先提交**放款申请**，后台处理后再发**放款确认**。两条消息分别在两个 topic 里。现在要找出“申请后 **30 分钟内**得到确认”的放款，并算出用了几分钟。

```
rf03.disb-request (request_id, loan_no, amount, request_time) ──┐
                                                                ├─► interval join ─► rf.rf03_disb_matched (MongoDB)
rf03.disb-confirm (confirm_id, request_id, status, confirm_time)┘    request_id 相同，且
                                                                     confirm_time 在 [request_time, request_time + 30 分钟] 内
```

参考教程：[Interval joins](https://developer.confluent.io/confluent-tutorials/joining-stream-stream/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/disb-confirm.txt](data/disb-confirm.txt) | 测试消息，发送到 Kafka topic `rf03.disb-confirm` |
| [data/disb-request.txt](data/disb-request.txt) | 测试消息，发送到 Kafka topic `rf03.disb-request` |

## 先理解两个新概念

**事件时间（event time）**：事件**实际发生**的时间，写在消息里，比如 `request_time`。它和 Flink **处理**这条消息的时间无关。

**Watermark**：Flink 用来判断“事件时间已经进行到哪了”的进度标记。

```sql
WATERMARK FOR request_time AS request_time - INTERVAL '5' SECOND
```

意思是：用 `request_time` 作为事件时间，并允许消息最多乱序 5 秒。当 watermark 走到 10:40，Flink 就认为 10:40 之前的消息都已经到齐了。

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
FROM disb_request r
JOIN disb_confirm c
  ON r.request_id = c.request_id
 AND c.confirm_time BETWEEN r.request_time AND r.request_time + INTERVAL '30' MINUTE
```

- 第一行条件 `r.request_id = c.request_id`：普通的 join 条件。
- 第二行条件 `BETWEEN ... AND ... + INTERVAL '30' MINUTE`：**时间区间**条件，有了它才叫 interval join。

**为什么要有时间区间？** 在流上做 join，Flink 要把两边的数据存在状态里，等另一边的数据到来。

| | 普通 join（只有 `ON r.id = c.id`） | interval join（再加时间区间） |
|---|---|---|
| 状态里存多久 | **永远**，因为另一边随时可能来 | 只存 30 分钟左右，watermark 超过后自动清理 |
| 状态大小 | 无限增长 | 有上限 |

join 之后，两边的时间列都还是事件时间属性，而一个 sink 只能接收一个，所以作业里用 `CAST(c.confirm_time AS TIMESTAMP(3))` 把 `confirm_time` 转成了普通时间类型。

## 运行（PowerShell）

**1. 先建 1 个分区的输入 topic**（原因见[顶层 README](../README_CN.md)）

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic rf03.disb-request --partitions 1
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic rf03.disb-confirm --partitions 1
```

**2. 发测试数据**

```powershell
docker exec kcat kcat -b broker:9092 -t rf03.disb-request -P -l "/examples/03. Routing & Filtering/03-interval-join/data/disb-request.txt"
docker exec kcat kcat -b broker:9092 -t rf03.disb-confirm -P -l "/examples/03. Routing & Filtering/03-interval-join/data/disb-confirm.txt"
```

测试数据设计：

| 申请 | 申请时间 | 确认 | 确认时间 | 相差 | 预期 |
|---|---|---|---|---|---|
| R001 | 10:00 | DISBURSED | 10:04 | 4 分钟 | ✅ 关联上 |
| R002 | 10:05 | DISBURSED | 10:50 | 45 分钟 | ❌ 超过 30 分钟 |
| R003 | 10:10 | （没有确认） | — | — | ❌ 没有另一边 |
| R004 | 10:20 | REJECTED | 10:21 | 1 分钟 | ✅ 关联上（状态是拒绝） |

**3. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Routing & Filtering/03-interval-join/job.sql"
```

**4. 看结果**

```powershell
'db.getSiblingDB("rf").rf03_disb_matched.find().forEach(x => printjson(x))' | docker exec -i mongo mongosh --quiet
```

**5. 停止作业**：Flink UI → `rf03-interval-join` → Cancel Job

## 运行结果

```
{
  _id: 'R001',
  amount: Decimal128('300000.00'),
  confirm_time: ISODate('2026-11-26T10:04:00.000Z'),
  loan_no: 'LN0001',
  minutes_to_confirm: 4,
  request_id: 'R001',
  request_time: ISODate('2026-11-26T10:00:00.000Z'),
  status: 'DISBURSED'
}
{
  _id: 'R004',
  amount: Decimal128('12000.00'),
  confirm_time: ISODate('2026-11-26T10:21:00.000Z'),
  loan_no: 'LN0004',
  minutes_to_confirm: 1,
  request_id: 'R004',
  request_time: ISODate('2026-11-26T10:20:00.000Z'),
  status: 'REJECTED'
}
```

和预期一致：R002 因为超过 30 分钟没有关联上，R003 因为没有确认消息也没有关联上。

时间显示成 `ISODate('...Z')`：`TIMESTAMP(3)` 没有时区信息，写入 MongoDB 时按 UTC 存储，**数值不变**（10:04 还是 10:04），只是多了个 `Z`。


## 自己试试

- 把 30 分钟改成 60 分钟，R002 应该也能关联上。
- 想找出“**没有**在 30 分钟内确认”的申请（R002、R003），用 inner join 做不到，需要 `LEFT JOIN`。改成 LEFT JOIN 再跑一次，观察 R002、R003 什么时候输出、输出成什么样。提示：要等 watermark 超过区间以后才能确定“确实没等到”，所以还需要再发一条时间更晚的数据，把 watermark 推过去。
