<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05-01 Count events by key：按 key 计数

[⬆ 返回首页](../../README_CN.md) | [05. Aggregations](../README_CN.md)

**场景**：持续更新每个账户的交易笔数和总金额。

```
ag01.txn ─► GROUP BY acct_no ─► agg.ag01_txn_count（MongoDB，每个账户一条文档）
```

参考教程：[Count events by key](https://developer.confluent.io/confluent-tutorials/aggregating-count/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/txn.txt](data/txn.txt) | 测试消息，发送到 Kafka topic `ag01.txn` |
| [data/txn-more.txt](data/txn-more.txt) | 第二批测试消息，发送到 Kafka topic `ag01.txn` |

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
INSERT INTO txn_count
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;
```

- 在流上，`GROUP BY` **永远不会结束**。Flink 在状态里保存每个账户当前的笔数和总额，每来一笔交易，就为这个账户输出一条**更新后**的结果。
- sink 定义了 `PRIMARY KEY (acct_no)`，所以每次更新都会覆盖这个账户的文档。
- `COUNT(*)` 数的是行数；`COUNT(某列)` 只数这一列不为 NULL 的行。

## 运行（PowerShell，在 examples 目录执行）

**1. 发第一批数据**（3 个账户共 6 笔交易）

```powershell
docker exec kcat kcat -b broker:9092 -t ag01.txn -P -l "/examples/05. Aggregations/01-count-by-key/data/txn.txt"
```

**2. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Aggregations/01-count-by-key/job.sql"
```

**3. 看结果**

```powershell
'db.getSiblingDB("agg").ag01_txn_count.find().sort({_id:1}).forEach(x => print(x.acct_no+"  count="+x.txn_count+"  total="+x.total_amount))' | docker exec -i mongo mongosh --quiet
```

```
A1001  count=3  total=200.00
A1002  count=2  total=400.00
A1003  count=1  total=75.00
```

**4. 发第二批数据**（A1002 再来一笔，A1004 第一笔），再执行一次第 3 步的查询

```powershell
docker exec kcat kcat -b broker:9092 -t ag01.txn -P -l "/examples/05. Aggregations/01-count-by-key/data/txn-more.txt"
```

```
A1001  count=3  total=200.00
A1002  count=3  total=500.00
A1003  count=1  total=75.00
A1004  count=1  total=500.00
```

A1002 的文档被**原地更新**（2 → 3）；A1004 是新增的。

**5. 停止作业**：Flink UI → `ag01-count-by-key` → Cancel Job

## 自己试试

- 加上 `COUNT(DISTINCT ...)` 或 `AVG(amount)`。
- 加上 `HAVING COUNT(*) >= 3`，只保留交易多的账户。当某个账户跨过这个门槛时，MongoDB 里会发生什么？
