<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05-07 Top-N：前 N 名

[⬆ 返回首页](../../README_CN.md) | [05. Aggregations](../README_CN.md)

**场景**：按刷卡总消费额排出前 3 名商户，并随着交易到来持续更新。

```
ag07.card_txn ─► 每个商户的总额 ─► 排名 ─► agg.ag07_top_merchants（MongoDB，3 条文档：第 1、2、3 名）
```

参考教程：[Top (or bottom) N events](https://developer.confluent.io/confluent-tutorials/top-N/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/card-txn.txt](data/card-txn.txt) | 测试消息，发送到 Kafka topic `ag07.card_txn` |
| [data/card-txn-more.txt](data/card-txn-more.txt) | 第二批测试消息，发送到 Kafka topic `ag07.card_txn` |

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
SELECT rn AS merchant_rank, merchant, total_spend
FROM (
  SELECT merchant, total_spend,
         ROW_NUMBER() OVER (ORDER BY total_spend DESC) AS rn
  FROM (
    SELECT merchant, SUM(amount) AS total_spend
    FROM card_txn
    GROUP BY merchant
  )
)
WHERE rn <= 3;
```

从里到外三层：

1. **每个商户的总额**：持续更新的 `GROUP BY`，和 [05-01](../01-count-by-key/README_CN.md) 一样。
2. **`ROW_NUMBER() OVER (ORDER BY total_spend DESC)`**：按总额给商户排名。`DESC` 得到前 N 名，`ASC` 得到后 N 名。加上 `PARTITION BY` 可以按组分别排名，比如按商户类别。
3. **`WHERE rn <= 3`**：只保留前 3 名。这个过滤必须写在外层查询；有了它，Flink 才会用高效的 Top-N 方式执行。

sink 的主键是名次（`merchant_rank`）：第 1 名的文档里永远是当前的第一名。总额变化时，Flink 重新计算排名，并更新名次有变化的文档。

## 运行（PowerShell，在 examples 目录执行）

**1. 发第一批数据**

```powershell
docker exec kcat kcat -b broker:9092 -t ag07.card_txn -P -l "/examples/05. Aggregations/07-top-n/data/card-txn.txt"
```

各商户总额：APPLE 999、NTUC 200、GRAB 100、SHOPEE 85、STARBUCKS 12。

**2. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/07-top-n/job.sql"
```

**3. 看结果**

```powershell
'db.getSiblingDB("agg").ag07_top_merchants.find().sort({_id:1}).forEach(x => print("#"+x.merchant_rank+"  "+x.merchant+"  "+x.total_spend))' | docker exec -i mongo mongosh --quiet
```

```
#1  APPLE  999.00
#2  NTUC  200.00
#3  GRAB  100.00
```

**4. 发第二批数据**（SHOPEE +300 → 385），再执行一次第 3 步的查询

```powershell
docker exec kcat kcat -b broker:9092 -t ag07.card_txn -P -l "/examples/05. Aggregations/07-top-n/data/card-txn-more.txt"
```

```
#1  APPLE  999.00
#2  SHOPEE  385.00
#3  NTUC  200.00
```

SHOPEE 升到第 2 名，NTUC 降到第 3 名，GRAB 掉出了前 3 名。

**5. 停止作业**：Flink UI → `ag07-top-n` → Cancel Job

## 自己试试

- 显示最后 2 名商户：`ORDER BY total_spend ASC`，`rn <= 2`。
- 改成按交易笔数排名，而不是按总额。
