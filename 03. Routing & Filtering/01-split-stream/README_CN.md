<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 03-01 Split：一条流拆成多条

[⬆ 返回首页](../../README_CN.md) | [03. Routing & Filtering](../README_CN.md)

**场景**：所有交易都在一个 topic 里。下游不同团队只关心各自的渠道：ATM 团队只要 ATM 交易，网银团队只要 ONLINE 交易，其它渠道单独放一个集合。

```
                                ┌─ channel = 'ATM'    ─► rf.rf01_txn_atm
rf01.txn-all ─► Flink 作业 ──────┼─ channel = 'ONLINE' ─► rf.rf01_txn_online
 (Kafka)                        └─ 其它（兜底）       ─► rf.rf01_txn_other     (MongoDB)
```

参考教程：[Split a stream into substreams](https://developer.confluent.io/confluent-tutorials/splitting/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/txn-all.txt](data/txn-all.txt) | 测试消息，发送到 Kafka topic `rf01.txn-all` |

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
EXECUTE STATEMENT SET
BEGIN
INSERT INTO txn_atm    SELECT * FROM txn_all WHERE channel = 'ATM';
INSERT INTO txn_online SELECT * FROM txn_all WHERE channel = 'ONLINE';
INSERT INTO txn_other  SELECT * FROM txn_all WHERE channel IS NULL OR channel NOT IN ('ATM', 'ONLINE');
END;
```

- **拆分 = 每个输出一条 `INSERT ... WHERE`**。
- **`EXECUTE STATEMENT SET`**：把几条 INSERT 合成**一个作业**，Kafka 数据只读一遍，然后分给三个分支。如果分开提交三个作业，就要读三遍，还要占 3 个 slot。
- **兜底分支**：最后一条用 `NOT IN` 加上 `IS NULL`，保证每条交易都有去处。不写兜底的话，`channel` 是 BRANCH、GIRO 或者 NULL 的交易会被**悄悄丢掉**。
- 三个 sink 表的主键都是 `txn_id`，在 MongoDB 里就是 `_id`。

## 运行（PowerShell）

**1. 发测试数据**（6 笔交易，渠道有 ATM、ONLINE、BRANCH、GIRO）

```powershell
docker exec kcat kcat -b broker:9092 -t rf01.txn-all -P -l "/examples/03. Routing & Filtering/01-split-stream/data/txn-all.txt"
```

**2. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Routing & Filtering/01-split-stream/job.sql"
```

**3. 看结果**（也可以在 Compass 里打开 `rf` 数据库下的这三个集合）

```powershell
'const d=db.getSiblingDB("rf"); ["rf01_txn_atm","rf01_txn_online","rf01_txn_other"].forEach(n=>{print("--- "+n); d[n].find().sort({_id:1}).forEach(x=>print(x._id+"  "+x.channel+"  "+x.amount))})' | docker exec -i mongo mongosh --quiet
```

**4. 停止作业**：Flink UI（<http://localhost:8081>）→ `rf01-split-stream` → Cancel Job

## 运行结果

```
--- rf01_txn_atm
T001  ATM  200.00
T005  ATM  100.00
--- rf01_txn_online
T002  ONLINE  1500.00
T004  ONLINE  88.50
--- rf01_txn_other
T003  BRANCH  50000.00
T006  GIRO  2300.00
```

6 笔交易全部分了出去，一笔不多、一笔不少。每条文档长这样：

```
{ _id: 'T001', txn_id: 'T001', acct_no: 'A1001', channel: 'ATM', amount: Decimal128('200.00'), ccy: 'SGD', event_time: '2026-11-26 09:00:00' }
```

在 Flink UI 里点开作业图，可以看到 **1 个 source 分出 3 个 sink**。

## 自己试试

- 在数据里加一笔 `"channel":null` 的交易，确认它进了 `rf01_txn_other`。
- 把 `txn_other` 那条 INSERT 删掉再跑一次（先按[顶层 README](../README_CN.md) 清空数据），看看 BRANCH 和 GIRO 的交易去哪了（答案：哪都没去，被丢掉了）。
