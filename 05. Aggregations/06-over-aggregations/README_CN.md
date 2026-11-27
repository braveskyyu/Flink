<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05-06 OVER aggregations：OVER 聚合

[⬆ 返回首页](../../README_CN.md) | [05. Aggregations](../README_CN.md)

**场景**：交易频率检查。对每笔刷卡交易，统计同一张卡在截至这笔交易的 1 小时内的交易笔数和消费额；1 小时内 4 笔或以上时做标记。

```
ag06.card_txn ─► 按卡片，在前 1 小时内 COUNT / SUM OVER ─► agg.ag06_txn_velocity（MongoDB，每笔交易一条文档）
```

参考教程：[OVER aggregations](https://developer.confluent.io/confluent-tutorials/over-aggregations/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/card-txn.txt](data/card-txn.txt) | 测试消息，发送到 Kafka topic `ag06.card_txn` |

## GROUP BY / 窗口 与 OVER 的区别

| | GROUP BY 或窗口聚合 | OVER 聚合 |
|---|---|---|
| 输出 | 每组或每个窗口一行 | **每条输入一行**，在原来的行上加聚合列 |
| 回答的问题 | “这个小时一共多少？” | “这笔交易之前的一小时内有多少？” |

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
SELECT txn_id, card_no, CAST(event_time AS TIMESTAMP(3)) AS event_time, amount,
       COUNT(*)    OVER w AS txn_count_1h,
       SUM(amount) OVER w AS spend_1h
FROM card_txn
WINDOW w AS (
  PARTITION BY card_no
  ORDER BY event_time
  RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW
)
```

- **`PARTITION BY card_no`**：每张卡分开算。不写的话，所有卡会合在一起算。
- **`ORDER BY event_time`**：必须写，而且必须是时间属性。
- **`RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW`**：按时间定义范围，即从当前行之前 1 小时到当前行。换成 `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW` 则表示“当前行和它前面的 2 行”。
- 标记 `txn_count_1h >= 4` 在外层查询里，基于内层查询的列计算。

## 运行（PowerShell，在 examples 目录执行）

**1. 先建 1 个分区的输入 topic**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ag06.card_txn --partitions 1
```

**2. 发测试数据**（CARD-9 在 12:00 的交易只用来推进 watermark）

```powershell
docker exec kcat kcat -b broker:9092 -t ag06.card_txn -P -l "/examples/05. Aggregations/06-over-aggregations/data/card-txn.txt"
```

**3. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/06-over-aggregations/job.sql"
```

**4. 看结果**

```powershell
'db.getSiblingDB("agg").ag06_txn_velocity.find().sort({event_time:1}).forEach(x => print(x._id+"  "+x.card_no+"  "+x.event_time.toISOString().substr(11,5)+"  amount="+x.amount+"  count_1h="+x.txn_count_1h+"  spend_1h="+x.spend_1h+"  high_velocity="+x.high_velocity))' | docker exec -i mongo mongosh --quiet
```

**5. 停止作业**：Flink UI → `ag06-over-aggregations` → Cancel Job

## 运行结果

```
K01  CARD-1  10:00  amount=100.00  count_1h=1  spend_1h=100.00  high_velocity=false
K02  CARD-2  10:10  amount=300.00  count_1h=1  spend_1h=300.00  high_velocity=false
K03  CARD-1  10:20  amount=50.00  count_1h=2  spend_1h=150.00  high_velocity=false
K04  CARD-1  10:40  amount=80.00  count_1h=3  spend_1h=230.00  high_velocity=false
K05  CARD-1  10:50  amount=900.00  count_1h=4  spend_1h=1130.00  high_velocity=true
K06  CARD-1  11:30  amount=20.00  count_1h=3  spend_1h=1000.00  high_velocity=false
```

- K05 是 CARD-1 在 1 小时内的第 4 笔交易（10:00、10:20、10:40、10:50），被标记出来。
- K06 在 11:30，它的范围是 10:30–11:30，所以只算 K04、K05、K06。
- CARD-2 的交易不会算进 CARD-1。

## 自己试试

- 把范围改成 `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW`，对比 `count_1h`。
- 加上 `AVG(amount) OVER w`，标记出远大于这张卡近期平均值的交易。
