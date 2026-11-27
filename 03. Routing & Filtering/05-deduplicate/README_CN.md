<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 03-05 Deduplicate：去掉重复事件

[⬆ 返回首页](../../README_CN.md) | [03. Routing & Filtering](../README_CN.md)

**场景**：支付系统因为重试、重放，同一笔支付（同一个 `txn_id`）被发了好几次。下游只能处理一次，比如发短信通知、记账。

```
rf05.payment（P001 ×3、P002 ×2、P003、P004）─► 去重 ─► rf.rf05_payment_dedup（每个 txn_id 一条）
   (Kafka)                                                (MongoDB，主键 txn_id)
```

参考教程：[Deduplicate events](https://developer.confluent.io/confluent-tutorials/deduplication/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/payment.txt](data/payment.txt) | 测试消息，发送到 Kafka topic `rf05.payment` |

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
SELECT txn_id, acct_no, amount, event_time
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY event_time ASC) AS rn
  FROM payment
)
WHERE rn = 1;
```

这是 Flink 官方的**固定写法**，要记住它的形状：

| 部分 | 意思 |
|---|---|
| `PARTITION BY txn_id` | 什么算“同一个事件”：txn_id 相同 |
| `ORDER BY event_time ASC` | 按什么排序：**必须是时间属性**（这里是定义了 watermark 的事件时间）。ASC 表示保留最早的一条，DESC 表示保留最晚的一条 |
| `WHERE rn = 1` | 每组只要排第一的那条 |

Flink 在状态里记住每个 txn_id 当前保留的是哪一条，之后再来同样的 txn_id，就和它比较事件时间。

## 输出为什么会有“修改”

按**事件时间**保留第一条时，可能先到一条 10:00:05 的 P001，后来又到一条 10:00:00 的 P001（更早，只是晚到了）。这时“第一条”要**改**成后到的这条。

所以这个查询的结果**不只是新增，还可能修改**。这对 sink 有要求：

| sink | 能接收修改吗 | 结果 |
|---|---|---|
| MongoDB（有主键 `txn_id`） | ✅ 能，按 `_id` 覆盖 | 本 case 的做法 |
| 普通 Kafka topic | ❌ 只能新增 | 不能直接使用 |
| upsert-kafka（有主键） | ✅ 能 | 另一种选择 |

如果 sink 只能接收新增，另一个办法是按**处理时间**去重（`proc_time AS PROCTIME()`，`ORDER BY proc_time ASC`）：先到达的就是第一条，之后不会再变，结果只有新增。代价是“第一条”变成了最先**到达**的那条，不一定是事件时间最早的那条。

## 和“按版本号保留最新”有什么不同

| | 按版本号保留最新（Top-N） | 本 case（Deduplication） |
|---|---|---|
| 目的 | 同一账户的多个**版本**，保留**最新**的 | 同一事件的多次**重复**，保留**第一次** |
| 排序 | `ORDER BY version DESC`（业务字段，任意列都可以） | `ORDER BY event_time ASC`（必须是时间属性） |
| Flink 里叫 | Top-N（N = 1） | Deduplication |

两种写法长得几乎一样，Flink 根据 ORDER BY 的是不是时间属性，用不同的方式执行。

## 运行（PowerShell）

**1. 先建 1 个分区的输入 topic**（原因见[顶层 README](../README_CN.md)）

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic rf05.payment --partitions 1
```

**2. 发测试数据**（7 条消息，其中 P001 重复 3 次、P002 重复 2 次）

```powershell
docker exec kcat kcat -b broker:9092 -t rf05.payment -P -l "/examples/03. Routing & Filtering/05-deduplicate/data/payment.txt"
```

**3. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Routing & Filtering/05-deduplicate/job.sql"
```

**4. 看结果**

```powershell
'db.getSiblingDB("rf").rf05_payment_dedup.find().forEach(x => printjson(x))' | docker exec -i mongo mongosh --quiet
```

**5. 停止作业**：Flink UI → `rf05-deduplicate` → Cancel Job

## 运行结果

```
{ _id: 'P001', acct_no: 'A1001', amount: Decimal128('100.00'),  event_time: ISODate('2026-11-26T10:00:00.000Z'), txn_id: 'P001' }
{ _id: 'P002', acct_no: 'A1002', amount: Decimal128('250.00'),  event_time: ISODate('2026-11-26T10:00:10.000Z'), txn_id: 'P002' }
{ _id: 'P003', acct_no: 'A1001', amount: Decimal128('75.50'),   event_time: ISODate('2026-11-26T10:00:20.000Z'), txn_id: 'P003' }
{ _id: 'P004', acct_no: 'A1003', amount: Decimal128('3000.00'), event_time: ISODate('2026-11-26T10:00:30.000Z'), txn_id: 'P004' }
```

7 条消息去重后剩 4 条。


## 自己试试

- 在 `payment.txt` 末尾加一条**事件时间更早**的 P003，例如 `"event_time":"2026-11-26 10:00:15"`、`"amount":70.00`。重新跑一次（先按[顶层 README](../README_CN.md) 清空数据），看 MongoDB 里 P003 是不是被改成了这条。这就是“修改”。
- 把 `ASC` 改成 `DESC`（保留最晚的一条），重新跑，对比结果。

## 状态会不会无限增长

会。Flink 要记住所有见过的 txn_id。生产环境一般会设置状态 TTL，例如 `SET 'table.exec.state.ttl' = '1 d';`，意思是只在 1 天内去重，超过 1 天的 txn_id 会被忘掉。
