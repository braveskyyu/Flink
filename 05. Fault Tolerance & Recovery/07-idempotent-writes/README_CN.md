<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05-07 幂等写入

[⬆ 返回首页](../../README_CN.md) | [05. Fault Tolerance & Recovery](../README_CN.md)

**场景**：一个作业把交易从 Kafka 复制到 MongoDB。TaskManager 崩溃后，Flink 会把上次 checkpoint 之后的交易**再处理一遍**，并再次写入 MongoDB。会不会因此产生重复，只取决于目标集合的 **key**。作业把同样的交易写到三个 key 不同的集合，方便对比。

```
                 ┌─► ft07_txn_append     没有主键              → 崩溃后有重复
ft07.txn ─► Flink┼─► ft07_txn_upsert     key = txn_id          → 没有重复（幂等）
                 └─► ft07_txn_uuid_key   key = 每行一个 UUID() → 有主键，但还是重复
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业：一个 source，三个 key 不同的 MongoDB sink |
| [data/txn-1.txt](data/txn-1.txt) | 第一批：I01 到 I05 |
| [data/txn-2.txt](data/txn-2.txt) | 第二批：I06 到 I08，在崩溃前发送 |

## 什么是幂等

一个写操作如果**做两次和做一次的结果一样**，就是**幂等**的。

MongoDB sink 是 **at-least-once**（至少一次）：故障后，作业退回到最近的 checkpoint，把那之后的行再写一遍（[05-01](../01-checkpoint-auto-restart/README_CN.md)）。这个 connector 不支持 exactly-once，所以结果对不对，取决于第二次写入有没有副作用：

| Sink | 一次写入做什么 | 同一行写两次 |
|---|---|---|
| 没有主键 | 插入一个新文档，MongoDB 生成新的 `_id` | 两个文档：**重复** |
| 主键来自数据（`txn_id`） | 写 `_id = txn_id` 的文档，已存在就覆盖（upsert） | 还是同一个文档，用相同的值覆盖：**幂等** |
| 主键在处理时生成（`UUID()`） | 也是 upsert，但每处理一次，key 都是新的 | 两个 `_id` 不同的文档：**重复** |

## 关键 SQL（完整版见 [job.sql](job.sql)）

```sql
-- (1) 没有主键
CREATE TABLE txn_append (txn_id STRING, acct_no STRING, amount DECIMAL(17, 2)) WITH (...);

-- (2) 主键来自数据
CREATE TABLE txn_upsert (
  txn_id STRING, acct_no STRING, amount DECIMAL(17, 2),
  PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (...);

-- (3) 主键在处理时生成
CREATE TABLE txn_uuid_key (
  id STRING, txn_id STRING, acct_no STRING, amount DECIMAL(17, 2),
  PRIMARY KEY (id) NOT ENFORCED
) WITH (...);

INSERT INTO txn_append   SELECT txn_id, acct_no, amount FROM txn;
INSERT INTO txn_upsert   SELECT txn_id, acct_no, amount FROM txn;
INSERT INTO txn_uuid_key SELECT UUID(), txn_id, acct_no, amount FROM txn;
```

`NOT ENFORCED` 的意思是 Flink 不检查 key 是否唯一，只用它来决定写哪个文档。

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

> ⚠️ 第 5 步会停掉 TaskManager，**所有**正在运行的作业都会停掉。请先取消其他作业。

**1. 发第一批，提交作业**

```powershell
docker exec kcat kcat -b broker:9092 -t ft07.txn -P -l "/examples/05. Fault Tolerance & Recovery/07-idempotent-writes/data/txn-1.txt"
```

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/07-idempotent-writes/job.sql"
```

**2. 查看结果**：每个集合的文档数、金额合计和交易 ID

```powershell
'const d=db.getSiblingDB("ft"); ["ft07_txn_append","ft07_txn_upsert","ft07_txn_uuid_key"].forEach(n => { const docs = d[n].find().toArray(); const ids = docs.map(x => x.txn_id).sort(); const total = docs.reduce((s, x) => s + parseFloat(x.amount.toString()), 0); print(n.padEnd(18) + "  " + String(docs.length).padStart(2) + " documents  total=" + total.toFixed(2) + "  " + ids.join(" ")) })' | docker exec -i mongo mongosh --quiet
```

```
ft07_txn_append      5 documents  total=17740.00  I01 I02 I03 I04 I05
ft07_txn_upsert      5 documents  total=17740.00  I01 I02 I03 I04 I05
ft07_txn_uuid_key    5 documents  total=17740.00  I01 I02 I03 I04 I05
```

**3. 等一个 checkpoint**：Flink UI（<http://localhost:8081>）→ `ft07-idempotent-writes` → **Checkpoints** 标签页，等到有一个完成的 checkpoint（最多 30 秒）。

**4. 下一个 checkpoint 一完成，就发第二批**，然后再执行第 2 步的查询

```powershell
docker exec kcat kcat -b broker:9092 -t ft07.txn -P -l "/examples/05. Fault Tolerance & Recovery/07-idempotent-writes/data/txn-2.txt"
```

```
ft07_txn_append      8 documents  total=30300.00  I01 I02 I03 I04 I05 I06 I07 I08
ft07_txn_upsert      8 documents  total=30300.00  I01 I02 I03 I04 I05 I06 I07 I08
ft07_txn_uuid_key    8 documents  total=30300.00  I01 I02 I03 I04 I05 I06 I07 I08
```

I06 到 I08 已经写进 MongoDB 了，但最后一个完成的 checkpoint 是在它们**之前**做的。

**5. 让 TaskManager 崩溃**，要快，在下一个 checkpoint 之前

```powershell
docker compose kill taskmanager
```

**6. 重新启动 TaskManager**

```powershell
docker compose start taskmanager
```

等作业重新变成 `RUNNING`，并且完成了一个**新的** checkpoint：Checkpoints 标签页的 *Overview* 里，**Latest Restore** 显示它是从哪个 checkpoint 恢复的；**History** 里能看到一个更新的、已完成的 checkpoint。测试时用了 1 到 2 分钟。

**7. 再执行第 2 步的查询**

```
ft07_txn_append     11 documents  total=42860.00  I01 I02 I03 I04 I05 I06 I06 I07 I07 I08 I08
ft07_txn_upsert      8 documents  total=30300.00  I01 I02 I03 I04 I05 I06 I07 I08
ft07_txn_uuid_key   11 documents  total=42860.00  I01 I02 I03 I04 I05 I06 I06 I07 I07 I08 I08
```

作业退回到第二批之前的 checkpoint，从 Kafka 重新读了 I06 到 I08，又写进了三个集合：

| 集合 | 结果 | 原因 |
|---|---|---|
| `ft07_txn_append` | I06–I08 出现**两次**，合计多了 12,560.00 | 每次写入都插入一个新文档 |
| `ft07_txn_upsert` | 每笔交易**只有一次**，合计正确 | 第二次写入用相同的值覆盖了同一个文档 |
| `ft07_txn_uuid_key` | I06–I08 出现**两次**，合计多了 12,560.00 | 重放的行拿到了新的 UUID，所以成了新文档 |

**8. 在每个集合里看一笔重放过的交易**

```powershell
'const d=db.getSiblingDB("ft"); ["ft07_txn_append","ft07_txn_upsert","ft07_txn_uuid_key"].forEach(n => { print("--- " + n); d[n].find({txn_id: "I07"}).forEach(x => print("_id=" + x._id + "  txn_id=" + x.txn_id + "  amount=" + x.amount)) })' | docker exec -i mongo mongosh --quiet
```

```
--- ft07_txn_append
_id=6b0f82d6b648740a0cdd32e6  txn_id=I07  amount=60.00
_id=6b0f83434ebe7e4ffaa3e99b  txn_id=I07  amount=60.00
--- ft07_txn_upsert
_id=I07  txn_id=I07  amount=60.00
--- ft07_txn_uuid_key
_id=f764c072-c2da-43a9-9d7d-c9e854e3bfee  txn_id=I07  amount=60.00
_id=18eda933-ec56-48ec-8598-2bc70a7fceab  txn_id=I07  amount=60.00
```

**9. 停止作业**：Flink UI → `ft07-idempotent-writes` → Cancel Job

## 怎么选 key

key 必须能标识**一条业务记录**，而且**每次处理同一条记录时都一样**：

| Key | 幂等吗 |
|---|---|
| 来自源数据的 ID：交易号、账号、`(账号, 日期)` | 是 |
| 聚合结果：`GROUP BY` 的列，比如 `acct_no`（[05-01](../01-checkpoint-auto-restart/README_CN.md)）或 `(channel, window_start)`（[04-03](../../04.%20Aggregations/03-tumbling-windows/README_CN.md)） | 是：sink 的主键就是 `GROUP BY` 的列 |
| `UUID()`、`RAND()`、`PROCTIME()`、`NOW()`、`CURRENT_TIMESTAMP` | 否：同一行再处理一次，值就不一样了 |
| 没有 key | 否 |

幂等写入只能防止重复，不能防止**旧数据**覆盖新数据。如果同一个 key 的消息可能乱序到达，见 [01-02](../../01.%20Kafka%20to%20MongoDB/02-key-ordering-and-dedup/README_CN.md)。目标是 Kafka 时，记录没法被覆盖，见 [05-06](../06-end-to-end-exactly-once/README_CN.md)。
