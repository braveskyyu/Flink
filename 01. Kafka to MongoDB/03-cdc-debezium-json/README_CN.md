<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 01-03 CDC with debezium-json：用 debezium-json 同步数据库变更

[⬆ 返回首页](../../README_CN.md) | [01. Kafka to MongoDB](../README_CN.md)

**场景**：CDC 工具（这里是 Debezium）盯住核心系统数据库里的贷款表，把每一次**新增、修改、删除**作为变更事件写进 Kafka。Flink 把这些变更应用到 MongoDB：MongoDB 保持和这张表一致（删除也会同步），按贷款类型的汇总在数据变化时也保持正确。

01-01 里每条消息都是一行数据的完整新版本，没有办法表示删除。这里每条消息说的是一行数据**发生了什么**。

```
                                                                               ┌─► bank.loan_account_cdc       （表的副本）
数据库表 LNS.LOAN_ACCOUNT ─(Debezium)─► Kafka: lnsdb.LNS.LOAN_ACCOUNT ─► Flink ┤
                                                                               └─► bank.loan_type_summary_cdc  （按贷款类型的笔数和余额）
```

本地环境里没有 Debezium：数据文件里的变更事件和 Debezium 写出来的格式完全一样，由 kcat 发到 Kafka。

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业，**重点看 (1)**：`debezium-json` 的 source 表 |
| [data/01-snapshot.txt](data/01-snapshot.txt) | 第一批：初始快照，3 行（`op = r`） |
| [data/02-changes.txt](data/02-changes.txt) | 第二批：一次新增（`c`）、一次修改（`u`）、一次删除（`d`） |

每行格式是 `key|value`：key 是这行数据的主键（`{"acct_no":"LN0001"}`），和 Debezium 的做法一样，所以同一行的所有变更都进同一个分区，保持顺序。

环境需要已经启动，见[安装](../../README_CN.md#安装)。

## Debezium 变更事件长什么样

LN0001 余额的一次修改（这里排版过；数据文件里是一行）：

```json
{
  "before": {"acct_no": "LN0001", "customer_id": "C1001", "loan_type": "HOUSING", "outstanding_bal": 420000.00, "status": "ACTIVE"},
  "after":  {"acct_no": "LN0001", "customer_id": "C1001", "loan_type": "HOUSING", "outstanding_bal": 415000.00, "status": "ACTIVE"},
  "source": {"connector": "db2", "db": "LNSDB", "schema": "LNS", "table": "LOAN_ACCOUNT", "snapshot": "false", "ts_ms": 1795572060000},
  "op": "u",
  "ts_ms": 1795572060100
}
```

| 字段 | 含义 |
|---|---|
| `before` | 变更前的行（新增时是 `null`） |
| `after` | 变更后的行（删除时是 `null`） |
| `op` | `r` = 初始快照时读出的行，`c` = 新增，`u` = 修改，`d` = 删除 |
| `source` | 变更来自哪里：数据库、schema、表、变更发生的时间（`ts_ms`）等 |
| `ts_ms` | Debezium 处理这条变更的时间 |

## 关键 SQL（完整版见 [job.sql](job.sql)）

**(1) source 表：`'format' = 'debezium-json'`**

```sql
CREATE TABLE loan_account_cdc (
  acct_no          STRING,
  customer_id      STRING,
  loan_type        STRING,
  outstanding_bal  DECIMAL(17, 2),
  status           STRING
) WITH (
  'connector' = 'kafka',
  'topic'     = 'lnsdb.LNS.LOAN_ACCOUNT',
  ...
  'format'    = 'debezium-json'
);
```

- 列定义的是**表的一行**（`before` / `after` 里面的内容），不是外层的信封。
- Flink 把每个事件变成 **changelog 行**：

| `op` | 变成 |
|---|---|
| `r`、`c` | INSERT `after` |
| `u` | UPDATE：先撤回旧行（`before`），再加入新行（`after`） |
| `d` | DELETE `before` |

从这里开始，这张表就像一张会随时间变化的数据库表，对它的任何查询在行被修改或删除时都保持正确。

**(2) 副本：每个变更直接传过去**

```sql
INSERT INTO loan_account_replica
SELECT acct_no, customer_id, loan_type, outstanding_bal, status
FROM loan_account_cdc;
```

MongoDB sink 定义了 `PRIMARY KEY (acct_no)`，所以 INSERT 或 UPDATE 会写入 `_id = acct_no` 的文档，**DELETE 会删除它**。

**(3) 汇总：在 changelog 上做聚合**

```sql
INSERT INTO loan_type_summary
SELECT loan_type, COUNT(*) AS loan_count, SUM(outstanding_bal) AS total_bal
FROM loan_account_cdc
GROUP BY loan_type;
```

LN0001 的余额从 420,000 变成 415,000 时，Flink 先从 HOUSING 的总额里减掉 420,000，再加上 415,000。LN0002 被删除时，它会从笔数和总额里扣掉。一个分组的最后一行被删除时，这个分组的文档也会被删除。

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

**1. 发第一批（快照）**

```powershell
docker exec kcat kcat -b broker:9092 -t lnsdb.LNS.LOAN_ACCOUNT -P -K '|' -l "/examples/01. Kafka to MongoDB/03-cdc-debezium-json/data/01-snapshot.txt"
```

**2. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/01. Kafka to MongoDB/03-cdc-debezium-json/job.sql"
```

**3. 查看结果**

```powershell
'const d=db.getSiblingDB("bank"); print("--- loan_account_cdc ---"); d.loan_account_cdc.find().sort({_id:1}).forEach(x=>print(x._id+"  "+x.loan_type+"  balance="+x.outstanding_bal+"  status="+x.status)); print("--- loan_type_summary_cdc ---"); d.loan_type_summary_cdc.find().sort({_id:1}).forEach(x=>print(x._id+"  count="+x.loan_count+"  total="+x.total_bal))' | docker exec -i mongo mongosh --quiet
```

结果：

```
--- loan_account_cdc ---
LN0001  HOUSING  balance=420000.00  status=ACTIVE
LN0002  PERSONAL  balance=30000.00  status=ACTIVE
LN0003  HOUSING  balance=650000.00  status=ACTIVE
--- loan_type_summary_cdc ---
HOUSING  count=2  total=1070000.00
PERSONAL  count=1  total=30000.00
```

**4. 发第二批：新增 LN0004、修改 LN0001、删除 LN0002**

```powershell
docker exec kcat kcat -b broker:9092 -t lnsdb.LNS.LOAN_ACCOUNT -P -K '|' -l "/examples/01. Kafka to MongoDB/03-cdc-debezium-json/data/02-changes.txt"
```

再执行第 3 步的查询：

```
--- loan_account_cdc ---
LN0001  HOUSING  balance=415000.00  status=ACTIVE     ← 修改了
LN0003  HOUSING  balance=650000.00  status=ACTIVE
LN0004  CAR  balance=55000.00  status=ACTIVE          ← 新增了
--- loan_type_summary_cdc ---
CAR  count=1  total=55000.00                          ← 新的分组
HOUSING  count=2  total=1065000.00                    ← 1,070,000 − 420,000 + 415,000
```

LN0002 从副本里消失了；PERSONAL 也从汇总里消失了，因为 LN0002 是它唯一的一笔贷款。

**5. 停止作业**：Flink UI（<http://localhost:8081>）→ `example-01-cdc-debezium-json` → Cancel Job。

## 一个坑：副本里不要放每个事件都不同的元数据

这个文件夹里的作业能正确删除 LN0002。但如果在副本里加上变更时间，删除就不生效了。比如在两张表和 `SELECT` 里都加上这一列元数据：

```sql
source_ts  TIMESTAMP_LTZ(3) METADATA FROM 'value.source.timestamp' VIRTUAL
```

这一点实际测试过：加了这一列后，第 4 步之后 **LN0002 还留在 `loan_account_cdc` 里**，而 `loan_type_summary_cdc` 仍然是对的。

**原因。** source 表没有主键，所以 Flink 在 MongoDB sink 前面加了一个 *upsert materializer*（`EXPLAIN` 里能看到 `upsertMaterialize=[true]`）。它会记住写出去的每一行；收到 DELETE 时，要在记住的行里找到**所有列都一模一样**的那一行，才把删除传给 MongoDB，找不到就丢掉。

不加 `source_ts`（也就是这里的作业）：

| | acct_no | loan_type | outstanding_bal | status |
|---|---|---|---|---|
| 记住的行（来自快照） | LN0002 | PERSONAL | 30000.00 | ACTIVE |
| DELETE（来自 `before`） | LN0002 | PERSONAL | 30000.00 | ACTIVE |

完全一样 → 删除生效。

加了 `source_ts`：

| | acct_no | loan_type | outstanding_bal | status | source_ts |
|---|---|---|---|---|---|
| 记住的行（来自快照） | LN0002 | PERSONAL | 30000.00 | ACTIVE | **09:00** |
| DELETE（来自 `before`） | LN0002 | PERSONAL | 30000.00 | ACTIVE | **10:02** |

`source_ts` 是每个**事件**发生的时间，新增和删除时不一样 → 对不上 → 删除被丢掉。

**实际使用时。** Debezium 删除事件里的 `before` 就是这行最后一次写入时的样子，所以这行数据本身的列总能对上。只有“描述事件、而不是描述这行数据”的值才会出问题：

| 可以放进副本 | 不要放进副本 |
|---|---|
| 表本身的列（`acct_no`、`outstanding_bal`、`status` 等），如果表里有 `last_updated` 这样的列也可以 | 每个事件都不同的元数据：`value.source.timestamp`、`value.ingestion-timestamp` |

如果需要在 MongoDB 里记录最后变更时间，最简单的办法是源表本身有一个 `last_updated` 列：它在 `before` 和 `after` 里都有，前后能对上。

## 用真实 Debezium topic 时要注意

- **消息 key**：Debezium 用表的主键作为消息 key，所以同一行的所有变更都在同一个分区、按顺序。没有 key 的话，同一行的 UPDATE 可能比 INSERT 先被处理。
- **消息里带 schema**：如果 Debezium 的 Kafka Connect converter 设置了 `schemas.enable = true`，每条消息会被包成 `{"schema": ..., "payload": ...}`。这种情况要在 source 表里加 `'debezium-json.schema-include' = 'true'`。
- **小数**：Debezium 默认把 `DECIMAL` 列写成编码后的字节，而不是数字。要把 Debezium 连接器的 `decimal.handling.mode` 设成 `string` 或 `double`，Flink 才能像示例数据那样按数字读。
- **Avro + Schema Registry**：把 `debezium-json` 换成 `'format' = 'debezium-avro-confluent'`。

## 要点总结

| | 01-01（普通 JSON） | 01-03（debezium-json） |
|---|---|---|
| 一条消息是 | 一行数据的新版本 | 一次变更：新增、修改或删除，带 `before` 和 `after` |
| 删除 | 做不到 | 同步到 MongoDB |
| 在上面做 `GROUP BY` | 每条消息都算一次，旧版本也算 | 行被修改或删除时仍然正确 |
