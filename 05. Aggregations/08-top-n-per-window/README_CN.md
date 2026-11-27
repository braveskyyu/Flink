<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05-08 Top-N per time window：窗口内 Top-N

[⬆ 返回首页](../../README_CN.md) | [05. Aggregations](../README_CN.md)

**场景**：每小时刷卡消费额前 2 名的商户。

```
ag08.card_txn ─► 每小时每个商户的消费额 ─► 在每个小时内排名 ─► agg.ag08_hourly_top_merchants（MongoDB，每小时 2 条文档）
```

参考教程：[Top (or bottom) N events per-time window](https://developer.confluent.io/confluent-tutorials/windowed-top-N/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/card-txn.txt](data/card-txn.txt) | 测试消息，发送到 Kafka topic `ag08.card_txn` |

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
SELECT window_start, window_end, rn AS merchant_rank, merchant, total_spend
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY total_spend DESC) AS rn
  FROM (
    SELECT window_start, window_end, merchant, SUM(amount) AS total_spend
    FROM TABLE(TUMBLE(TABLE card_txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
    GROUP BY window_start, window_end, merchant
  )
)
WHERE rn <= 2;
```

它是 [05-03](../03-tumbling-windows/README_CN.md)（每小时每个商户的消费额）和 [05-07](../07-top-n/README_CN.md)（排名）的组合。和 05-07 的区别在于 **`PARTITION BY window_start, window_end`**：每个小时单独排名。

| | 05-07 Top-N | 05-08 窗口内 Top-N |
|---|---|---|
| 排名范围 | 到目前为止的所有数据 | 每个窗口单独排名 |
| 结果 | 总额一变就更新 | 每个窗口关闭时输出一次，之后不再变 |
| 状态 | 随商户数量增长 | 每个窗口结束后清理 |

## 运行（PowerShell，在 examples 目录执行）

**1. 先建 1 个分区的输入 topic**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ag08.card_txn --partitions 1
```

**2. 发测试数据**（12:10 的交易把 watermark 推过 12:00）

```powershell
docker exec kcat kcat -b broker:9092 -t ag08.card_txn -P -l "/examples/05. Aggregations/08-top-n-per-window/data/card-txn.txt"
```

**3. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/08-top-n-per-window/job.sql"
```

**4. 看结果**

```powershell
'db.getSiblingDB("agg").ag08_hourly_top_merchants.find().sort({window_start:1, merchant_rank:1}).forEach(x => print(x.window_start.toISOString().substr(11,5)+"-"+x.window_end.toISOString().substr(11,5)+"  #"+x.merchant_rank+"  "+x.merchant+"  "+x.total_spend))' | docker exec -i mongo mongosh --quiet
```

**5. 停止作业**：Flink UI → `ag08-top-n-per-window` → Cancel Job

## 运行结果

各小时的输入：10:00–11:00 NTUC 230、GRAB 100、APPLE 50；11:00–12:00 APPLE 999、SHOPEE 300、GRAB 20。

```
10:00-11:00  #1  NTUC  230.00
10:00-11:00  #2  GRAB  100.00
11:00-12:00  #1  APPLE  999.00
11:00-12:00  #2  SHOPEE  300.00
```

APPLE 在第一个小时排第三，在第二个小时排第一：每个小时各自排名。12:00–13:00 这个小时还没有结束。

## 自己试试

- 每小时只显示第一名（`rn = 1`）。
- 改成 30 分钟的窗口，对比结果。
