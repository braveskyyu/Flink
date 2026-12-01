<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 04-02 Min or max value by key：按 key 取最小 / 最大值

[⬆ 返回首页](../../README_CN.md) | [04. Aggregations](../README_CN.md)

**场景**：持续维护每个账户最小和最大的一笔交易。

```
ag02.txn ─► GROUP BY acct_no：MIN / MAX ─► agg.ag02_txn_min_max（MongoDB，每个账户一条文档）
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/txn.txt](data/txn.txt) | 测试消息，发送到 Kafka topic `ag02.txn` |

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
INSERT INTO txn_min_max
SELECT acct_no, MIN(amount) AS min_amount, MAX(amount) AS max_amount, COUNT(*) AS txn_count
FROM txn
GROUP BY acct_no;
```

`MIN` 和 `MAX` 和 [04-01](../01-count-by-key/README_CN.md) 里的 `COUNT` 一样：每个账户一个持续更新的结果，保存在状态里。同一个 `GROUP BY` 里可以同时算多个聚合值。

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

**1. 发测试数据**

```powershell
docker exec kcat kcat -b broker:9092 -t ag02.txn -P -l "/examples/04. Aggregations/02-min-max-by-key/data/txn.txt"
```

**2. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Aggregations/02-min-max-by-key/job.sql"
```

**3. 看结果**

```powershell
'db.getSiblingDB("agg").ag02_txn_min_max.find().sort({_id:1}).forEach(x => print(x.acct_no+"  min="+x.min_amount+"  max="+x.max_amount+"  count="+x.txn_count))' | docker exec -i mongo mongosh --quiet
```

**4. 停止作业**：Flink UI → `ag02-min-max-by-key` → Cancel Job

## 运行结果

```
A1001  min=35.50  max=980.00  count=3
A1002  min=40.00  max=2500.00  count=2
A1003  min=75.00  max=75.00  count=1
```

A1003 只有一笔交易，所以最小值和最大值相同。
