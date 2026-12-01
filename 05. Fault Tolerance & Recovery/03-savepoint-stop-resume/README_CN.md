<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05-03 带 savepoint 停止并恢复

[⬆ 返回首页](../../README_CN.md) | [05. Fault Tolerance & Recovery](../README_CN.md)

**场景**：一个运行中的作业需要主动停掉，比如升级 Flink，或者迁移到另一个集群。停机期间新的交易还在不断到来。作业再次启动时，每个账户的统计要接着原来的继续算。

```
ft03.txn ─► GROUP BY acct_no（状态）─► ft.ft03_account_totals
                    │
                    └─ 带 savepoint 停止 ─► /tmp/flink-savepoints/savepoint-<id> ─► 从它恢复
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业（从 consumer group 已提交的 offset 开始读） |
| [data/txn-1.txt](data/txn-1.txt) | 第 1 批：4 笔交易，停止前发送到 Kafka topic `ft03.txn` |
| [data/txn-2.txt](data/txn-2.txt) | 第 2 批：3 笔交易，在作业停止期间发送 |

## 关键 SQL（完整版见 [job.sql](job.sql)）

```sql
CREATE TABLE txn (...) WITH (
  'connector' = 'kafka', 'topic' = 'ft03.txn',
  'properties.group.id' = 'ft03',
  'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
  ...
);

INSERT INTO account_totals
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;
```

- `group-offsets`：从这个 consumer group 上次提交到 Kafka 的 offset 开始读（Flink 在每个 checkpoint 完成后提交）。还没有提交过 offset 时，`auto.offset.reset = earliest` 让它从第一条消息开始。生产环境一般都这样设置。
- 作业**从 savepoint 恢复**时，Flink 会忽略这个启动模式，改用 savepoint 里保存的 offset。

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

**1. 发送第 1 批并提交作业**

```powershell
docker exec kcat kcat -b broker:9092 -t ft03.txn -P -l "/examples/05. Fault Tolerance & Recovery/03-savepoint-stop-resume/data/txn-1.txt"
```

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/03-savepoint-stop-resume/job.sql"
```

**2. 查看结果**

```powershell
'db.getSiblingDB("ft").ft03_account_totals.find().sort({_id:1}).forEach(x => print(x._id+"  count="+x.txn_count+"  total="+x.total_amount))' | docker exec -i mongo mongosh --quiet
```

```
A1001  count=2  total=150.00
A1002  count=1  total=250.00
A1003  count=1  total=75.00
```

**3. 找到作业 ID**（`WARNING: Unknown module` 那几行可以忽略）

```powershell
docker compose exec jobmanager ./bin/flink list -r
```

```
------------------ Running/Restarting Jobs -------------------
30.11.2026 02:05:37 : 677a25173a6d8faecf0f4178ebd8ff30 : ft03-savepoint-stop-resume (RUNNING)
```

**4. 带 savepoint 停止作业**（换成你的作业 ID）

```powershell
docker compose exec jobmanager ./bin/flink stop --savepointPath file:///tmp/flink-savepoints 677a25173a6d8faecf0f4178ebd8ff30
```

```
Savepoint completed. Path: file:/tmp/flink-savepoints/savepoint-677a25-020040033e6a
```

记下这个路径。作业现在是 `FINISHED`。和 *Cancel Job* 不同，`flink stop` 会先做一个 savepoint，保存状态和 Kafka offset，然后再正常关闭作业。

**5. 在作业停止期间发送第 2 批**

```powershell
docker exec kcat kcat -b broker:9092 -t ft03.txn -P -l "/examples/05. Fault Tolerance & Recovery/03-savepoint-stop-resume/data/txn-2.txt"
```

MongoDB 不会变化，因为没有作业在运行。

**6. 先看错误的做法：不带 savepoint 重新启动作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/03-savepoint-stop-resume/job.sql"
```

执行第 2 步的查询：

```
A1001  count=1  total=200.00     ← 应该是 3 / 350.00
A1002  count=1  total=150.00     ← 应该是 2 / 400.00
A1003  count=1  total=75.00
A1004  count=1  total=500.00
```

新作业从已提交的 Kafka offset 开始读，所以只读到了第 2 批。但它的**状态是空的**：它已经不知道 A1001 之前有 2 笔交易，于是从 0 开始算，并覆盖了原本正确的文档。**只有 Kafka offset 是不够的，状态在 savepoint 里。**

取消这个作业：Flink UI → `ft03-savepoint-stop-resume` → Cancel Job。

**7. 正确的做法：从 savepoint 恢复**（换成你在第 4 步拿到的 savepoint 路径）

```powershell
docker compose run --rm sql-client bin/sql-client.sh -D "execution.savepoint.path=file:/tmp/flink-savepoints/savepoint-677a25-020040033e6a" -f "/examples/05. Fault Tolerance & Recovery/03-savepoint-stop-resume/job.sql"
```

`-D` 后面的值要保留引号：不加引号的话，PowerShell 会在点号处把参数拆开，这个选项就不生效了。

执行第 2 步的查询：

```
A1001  count=3  total=350.00
A1002  count=2  total=400.00
A1003  count=1  total=75.00
A1004  count=1  total=500.00
```

全部正确：作业从 savepoint 恢复了各账户的笔数，并从 savepoint 里保存的 offset 开始读 Kafka，所以正好读到第 2 批。**Checkpoints** 标签页 → *Overview* → **Latest Restore** 显示的就是这个 savepoint 路径。

**8. 停止作业**：Flink UI → `ft03-savepoint-stop-resume` → Cancel Job。

## Checkpoint 和 savepoint 的区别

| | Checkpoint | Savepoint |
|---|---|---|
| 谁来做 | Flink 按间隔自动做 | 你自己，用 `flink stop` / `flink savepoint` 或 REST API |
| 用来做什么 | 故障恢复 | 计划内停机：升级、维护、迁移作业、调整并行度 |
| 作业结束后是否保留 | 默认不保留（见 [case 4](../04-resume-from-checkpoint/README_CN.md)） | 保留，直到你删掉它 |
| 怎么恢复 | 自动重启 | 提交作业时指定 `execution.savepoint.path` |

## 要点总结

- 有状态的作业要停下来、之后再继续，就要**带 savepoint 停止**，然后**从这个 savepoint 恢复**。直接重新启动会丢掉状态，即使 Kafka offset 是对的。
- 恢复时要用**同样的 SQL**。修改查询（比如在 `GROUP BY` 里加一列）会改变作业保存的状态，savepoint 可能就对不上了。
- 为什么不直接从头重新读 topic（`earliest-offset`）？只有 Kafka 还保留着所有消息，这样才能重建状态。Topic 只保留一段时间的消息（默认 7 天），而且重新读几个月的数据也很慢。
