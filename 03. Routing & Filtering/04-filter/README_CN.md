<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 03-04 Filter：过滤

[⬆ 返回首页](../../README_CN.md) | [03. Routing & Filtering](../README_CN.md)

**场景**：从所有交易里挑出需要**人工复核**的交易，规则是：
- 新币（SGD）交易
- 金额 ≥ 10,000
- 渠道是 ONLINE 或 BRANCH
- 备注里不含 `TEST`（排除测试数据）

```
rf04.txn (Kafka) ─► WHERE 条件 ─► rf.rf04_txn_review (MongoDB，主键 txn_id)
```

参考教程：[Filter a stream of events](https://developer.confluent.io/confluent-tutorials/filtering/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/txn.txt](data/txn.txt) | 测试消息，发送到 Kafka topic `rf04.txn` |

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
INSERT INTO txn_review
SELECT *
FROM txn
WHERE ccy = 'SGD'
  AND amount >= 10000
  AND channel IN ('ONLINE', 'BRANCH')
  AND COALESCE(remark, '') NOT LIKE '%TEST%';
```

过滤就是 `WHERE`，**和普通数据库的 SQL 写法完全一样**。这是 Flink SQL 最容易上手的部分。

唯一要特别注意的是 **NULL**：
- `remark NOT LIKE '%TEST%'`：当 remark 是 NULL 时，结果既不是 true 也不是 false，而是“未知”。WHERE 只保留 true 的行，所以 **remark 为 NULL 的交易会被悄悄过滤掉**。
- `COALESCE(remark, '')`：把 NULL 当成空字符串，空字符串不包含 TEST，结果是 true，交易就会被保留。

## 运行（PowerShell）

**1. 发测试数据**

```powershell
docker exec kcat kcat -b broker:9092 -t rf04.txn -P -l "/examples/03. Routing & Filtering/04-filter/data/txn.txt"
```

测试数据设计：

| 交易 | 渠道 | 金额 | 币种 | 备注 | 预期 | 原因 |
|---|---|---|---|---|---|---|
| T101 | ONLINE | 15,000 | SGD | rent | ✅ | 全部满足 |
| T102 | ATM | 20,000 | SGD | null | ❌ | 渠道不对 |
| T103 | BRANCH | 9,999.99 | SGD | car | ❌ | 差一分钱不到 10,000 |
| T104 | ONLINE | 50,000 | USD | invest | ❌ | 不是 SGD |
| T105 | BRANCH | 120,000 | SGD | **null** | ✅ | 靠 COALESCE 才保留下来 |
| T106 | ONLINE | 30,000 | SGD | UAT TEST | ❌ | 测试数据 |

**2. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Routing & Filtering/04-filter/job.sql"
```

**3. 看结果**

```powershell
'db.getSiblingDB("rf").rf04_txn_review.find().forEach(x => printjson(x))' | docker exec -i mongo mongosh --quiet
```

**4. 停止作业**：Flink UI → `rf04-filter` → Cancel Job

## 运行结果

```
{
  _id: 'T101',
  acct_no: 'A1001',
  amount: Decimal128('15000.00'),
  ccy: 'SGD',
  channel: 'ONLINE',
  event_time: '2026-11-26 09:00:00',
  remark: 'rent',
  txn_id: 'T101'
}
{
  _id: 'T105',
  acct_no: 'A1005',
  amount: Decimal128('120000.00'),
  ccy: 'SGD',
  channel: 'BRANCH',
  event_time: '2026-11-26 09:04:00',
  remark: null,
  txn_id: 'T105'
}
```

## 自己试试

- 把 `COALESCE(remark, '')` 改回 `remark`，重新跑一次（先按[顶层 README](../README_CN.md) 清空数据），T105 就会消失。这是很常见、也很难发现的 bug。
- 用交互模式直接查：去掉提交命令最后的 `-f "/examples/03. Routing & Filtering/04-filter/job.sql"`，进入 `Flink SQL>` 提示符后，粘贴 job.sql 里的 `CREATE TABLE txn ...`，再执行 `SELECT * FROM txn WHERE amount >= 10000;`，结果会直接显示在终端里，适合边改边试。
