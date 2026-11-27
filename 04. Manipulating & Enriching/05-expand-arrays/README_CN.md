<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 04-05 Expand arrays into rows：数组展开成多行

[⬆ 返回首页](../../README_CN.md) | [04. Manipulating & Enriching](../README_CN.md)

**场景**：每笔贷款一条消息，所有分期（tranche）都放在一个数组里。下游希望**每个分期一条文档**。

```
me05.loan（LN0001: [T1, T2, T3]）─► CROSS JOIN UNNEST ─► me.me05_tranche（LN0001-T1、LN0001-T2、LN0001-T3）
```

参考教程：[Expand arrays into rows per element](https://developer.confluent.io/confluent-tutorials/array-expansion/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/loan.txt](data/loan.txt) | 测试消息，发送到 Kafka topic `me05.loan` |

## 关键 SQL（完整见 [job.sql](job.sql)）

对象组成的 JSON 数组，定义成 ROW 的数组：

```sql
tranches  ARRAY<ROW<tranche_no STRING, amount DECIMAL(17, 2), status STRING>>
```

展开方式：

```sql
SELECT l.loan_no, t.tranche_no, l.customer_id, t.amount, t.status
FROM loan AS l
CROSS JOIN UNNEST(l.tranches) AS t (tranche_no, amount, status);
```

- **`UNNEST(l.tranches)`**：把当前这一行的数组变成一张小表，每个元素一行。
- **`CROSS JOIN`**：每笔贷款和它自己数组里的每一行组合，所以有 3 个分期的贷款会变成 3 行，每行都带着 `loan_no` 和 `customer_id`。
- **`AS t (tranche_no, amount, status)`**：给每个元素的字段起名字。
- 数组是**空的**贷款，用 `CROSS JOIN` 时**一行都不会产生**。
- sink 的主键是 `(loan_no, tranche_no)`，因为分期号只在同一笔贷款里唯一。

## 运行（PowerShell，在 examples 目录执行）

**1. 发测试数据**（LN0001 有 3 个分期，LN0002 有 1 个，LN0003 没有）

```powershell
docker exec kcat kcat -b broker:9092 -t me05.loan -P -l "/examples/04. Manipulating & Enriching/05-expand-arrays/data/loan.txt"
```

**2. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Manipulating & Enriching/05-expand-arrays/job.sql"
```

**3. 看结果**

```powershell
'db.getSiblingDB("me").me05_tranche.find().sort({_id:1}).forEach(x => print(x.loan_no+"  "+x.tranche_no+"  "+x.customer_id+"  "+x.amount+"  "+x.status))' | docker exec -i mongo mongosh --quiet
```

**4. 停止作业**：Flink UI → `me05-expand-arrays` → Cancel Job

## 运行结果

```
LN0001  T1  C1001  200000.00  DISBURSED
LN0001  T2  C1001  100000.00  DISBURSED
LN0001  T3  C1001  50000.00  PENDING
LN0002  T1  C1002  80000.00  DISBURSED
```

3 条消息变成了 4 条文档。LN0003 没有分期，所以没有产生文档。

## 自己试试

- 没有分期的贷款也保留：把 `CROSS JOIN UNNEST(...) AS t (...)` 换成 `LEFT JOIN UNNEST(l.tranches) AS t (tranche_no, amount, status) ON TRUE`。LN0003 会出现，分期字段都是 NULL；因为 `tranche_no` 是 sink 主键的一部分，要换成不为 NULL 的值，比如 select `COALESCE(t.tranche_no, '-')`。
- 改成统计每笔贷款有几个分期：`CARDINALITY(l.tranches)`。
