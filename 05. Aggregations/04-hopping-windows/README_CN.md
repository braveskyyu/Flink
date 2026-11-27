<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05-04 Hopping windows：滑动窗口

[⬆ 返回首页](../../README_CN.md) | [05. Aggregations](../README_CN.md)

**场景**：每 30 分钟重新计算一次每张卡过去 1 小时的消费。

```
ag04.card_txn ─► 按卡片、1 小时 HOP 窗口、每 30 分钟一个 ─► agg.ag04_rolling_spend（MongoDB，每张卡每个窗口一条文档）
```

参考教程：[Hopping windows](https://developer.confluent.io/confluent-tutorials/hopping-windows/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/card-txn.txt](data/card-txn.txt) | 测试消息，发送到 Kafka topic `ag04.card_txn` |

## 滑动窗口

长度固定，每隔一个 *slide*（滑动步长）开始一个新窗口；步长小于窗口长度时，窗口之间会**重叠**。窗口长度 1 小时、步长 30 分钟时，每条事件属于 2 个窗口：

```
09:30 ──────── 10:30
      10:00 ──────── 11:00
            10:30 ──────── 11:30
                  11:00 ──────── 12:00
   ▲ 10:10 同时属于 09:30-10:30 和 10:00-11:00
```

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
SELECT card_no, window_start, window_end, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM TABLE(HOP(TABLE card_txn, DESCRIPTOR(event_time), INTERVAL '30' MINUTE, INTERVAL '1' HOUR))
GROUP BY card_no, window_start, window_end;
```

- `HOP(TABLE t, DESCRIPTOR(时间列), 步长, 窗口长度)`：注意**步长写在窗口长度前面**。
- 步长等于窗口长度时，窗口不再重叠，HOP 就变成了 TUMBLE。
- 某张卡在某个窗口里没有事件，就不会为它输出这一行。

## 运行（PowerShell，在 examples 目录执行）

**1. 先建 1 个分区的输入 topic**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ag04.card_txn --partitions 1
```

**2. 发测试数据**（CARD-9 在 12:40 的交易只用来推进 watermark）

```powershell
docker exec kcat kcat -b broker:9092 -t ag04.card_txn -P -l "/examples/05. Aggregations/04-hopping-windows/data/card-txn.txt"
```

**3. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/04-hopping-windows/job.sql"
```

**4. 看结果**

```powershell
'db.getSiblingDB("agg").ag04_rolling_spend.find().sort({card_no:1, window_start:1}).forEach(x => print(x.card_no+"  "+x.window_start.toISOString().substr(11,5)+"-"+x.window_end.toISOString().substr(11,5)+"  count="+x.txn_count+"  total="+x.total_amount))' | docker exec -i mongo mongosh --quiet
```

**5. 停止作业**：Flink UI → `ag04-hopping-windows` → Cancel Job

## 运行结果

输入：CARD-1 在 10:10 消费 100、10:40 消费 200、11:10 消费 50；CARD-2 在 10:20 消费 500。

```
CARD-1  09:30-10:30  count=1  total=100.00
CARD-1  10:00-11:00  count=2  total=300.00
CARD-1  10:30-11:30  count=2  total=250.00
CARD-1  11:00-12:00  count=1  total=50.00
CARD-2  09:30-10:30  count=1  total=500.00
CARD-2  10:00-11:00  count=1  total=500.00
```

每笔交易都被算进两个相邻的窗口，于是每 30 分钟就能得到一个“过去 1 小时”的数字。

## 自己试试

- 把步长改成 `INTERVAL '15' MINUTE`。现在每条事件属于几个窗口？
- 把步长改成 `INTERVAL '1' HOUR`，和 [05-03](../03-tumbling-windows/README_CN.md) 的结果对比。
