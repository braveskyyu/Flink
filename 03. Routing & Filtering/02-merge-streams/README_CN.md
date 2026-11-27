<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 03-02 Merge：多条流合成一条

[⬆ 返回首页](../../README_CN.md) | [03. Routing & Filtering](../README_CN.md)

**场景**：存款、定存、贷款三个系统各自往自己的 topic 写交易，**字段名都不一样**。下游希望在一个集合里看到所有交易，而且格式统一。

```
rf02.txn-deposit       (acct_no, txn_amt, txn_code ...) ──┐
rf02.txn-time-deposit  (td_no, amount, action ...)       ──┼─► Flink 作业 ─► rf.rf02_txn_unified
rf02.txn-loan          (loan_no, repay_amt ...)           ──┘                (source_system, account_no, amount, ccy, txn_type, event_time)
```

参考教程：[Merge many streams into one](https://developer.confluent.io/confluent-tutorials/merging/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/txn-deposit.txt](data/txn-deposit.txt) | 测试消息，发送到 Kafka topic `rf02.txn-deposit` |
| [data/txn-time-deposit.txt](data/txn-time-deposit.txt) | 测试消息，发送到 Kafka topic `rf02.txn-time-deposit` |
| [data/txn-loan.txt](data/txn-loan.txt) | 测试消息，发送到 Kafka topic `rf02.txn-loan` |

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
INSERT INTO txn_unified
SELECT 'DEPOSIT' AS source_system, acct_no AS account_no, txn_amt AS amount, ccy, txn_code AS txn_type, event_time
FROM txn_deposit
UNION ALL
SELECT 'TIME_DEPOSIT', td_no, amount, ccy, action, event_time
FROM txn_time_deposit
UNION ALL
SELECT 'LOAN', loan_no, repay_amt, 'SGD', 'REPAYMENT', event_time
FROM txn_loan;
```

- **合并 = `UNION ALL`**：把几个 SELECT 的结果首尾相接。
- 每个 SELECT 负责把自己系统的字段“**翻译**”成统一格式。`UNION ALL` 要求每个 SELECT 的**列数、顺序、类型一致**，列名以第一个 SELECT 为准。
- **`'DEPOSIT' AS source_system`**：加一个常量列，标记数据来自哪个系统。
- 贷款还款消息里**没有**币种和交易类型，用常量 `'SGD'`、`'REPAYMENT'` 补上。
- 是 `UNION ALL`，不是 `UNION`：`UNION` 会去重，在流上需要把所有数据都存在状态里，开销很大，这里也不需要。
- 另一种写法：分别写三条 `INSERT INTO txn_unified SELECT ...`，放进 `EXECUTE STATEMENT SET`，效果一样（Confluent 教程就是这样写的）。

**主键为什么是三个字段**：`PRIMARY KEY (source_system, account_no, event_time)`

- 只用 `account_no`：不同系统的账号可能重复，而且同一账号的多笔交易会互相覆盖。
- 加上 `source_system` 和 `event_time`，才能唯一标识一笔交易。
- 多字段主键在 MongoDB 里变成嵌套的 `_id`。

## 运行（PowerShell）

**1. 发测试数据**（存款 2 笔、定存 2 笔、贷款 1 笔）

```powershell
docker exec kcat kcat -b broker:9092 -t rf02.txn-deposit -P -l "/examples/03. Routing & Filtering/02-merge-streams/data/txn-deposit.txt"
docker exec kcat kcat -b broker:9092 -t rf02.txn-time-deposit -P -l "/examples/03. Routing & Filtering/02-merge-streams/data/txn-time-deposit.txt"
docker exec kcat kcat -b broker:9092 -t rf02.txn-loan -P -l "/examples/03. Routing & Filtering/02-merge-streams/data/txn-loan.txt"
```

**2. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Routing & Filtering/02-merge-streams/job.sql"
```

**3. 看结果**

```powershell
'db.getSiblingDB("rf").rf02_txn_unified.find().sort({_id:1}).forEach(x => print(x.source_system+"  "+x.account_no+"  "+x.amount+"  "+x.ccy+"  "+x.txn_type+"  "+x.event_time))' | docker exec -i mongo mongosh --quiet
```

**4. 停止作业**：Flink UI → `rf02-merge-streams` → Cancel Job

## 运行结果

```
DEPOSIT  A1001  200.00  SGD  WITHDRAWAL  2026-11-26 09:00:00
DEPOSIT  A1002  1500.00  SGD  DEPOSIT  2026-11-26 09:05:00
LOAN  LN0001  5000.00  SGD  REPAYMENT  2026-11-26 09:02:00
TIME_DEPOSIT  TD5001  100000.00  SGD  PLACEMENT  2026-11-26 09:01:00
TIME_DEPOSIT  TD5002  20000.00  USD  MATURITY  2026-11-26 09:06:00
```

5 笔交易都进来了，格式统一。其中一条文档长这样：

```
{
  _id: { source_system: 'DEPOSIT', account_no: 'A1001', event_time: '2026-11-26 09:00:00' },
  source_system: 'DEPOSIT', account_no: 'A1001', amount: Decimal128('200.00'), ccy: 'SGD', txn_type: 'WITHDRAWAL', ...
}
```

**注意顺序**：`UNION ALL` 只负责合并，**不保证顺序**。三个 source 是并行读取的，谁先读到谁先写。上面的查询命令按 `_id` 排序，所以看不出写入顺序；去掉 `.sort({_id:1})` 再查，每次的顺序可能都不一样。

## 自己试试

- 给贷款的消息加一个 `ccy` 字段，然后修改 SQL，用消息里的币种代替常量 `'SGD'`。
- 把主键改成只有 `account_no`，再往 `rf02.txn-deposit` 发一笔 A1001 的新交易，看看旧的那笔是不是被覆盖了。
