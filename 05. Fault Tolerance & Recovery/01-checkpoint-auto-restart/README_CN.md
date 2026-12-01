<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05-01 Checkpoint 与自动重启

[⬆ 返回首页](../../README_CN.md) | [05. Fault Tolerance & Recovery](../README_CN.md)

**场景**：一个作业按账户持续统计交易笔数和总额。运行它的 TaskManager 崩溃了。Flink 自己从最近的 checkpoint 重启作业，统计结果依然正确：没有丢，也没有重复计算。

```
ft01.txn ─► GROUP BY acct_no（状态）─► ft.ft01_account_totals
                    │
                    └─ 每 30 秒一次 checkpoint ─► /tmp/flink-checkpoints/<作业 ID>/chk-<n>
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业，开启了 checkpoint 并设置了重启策略 |
| [data/txn-1.txt](data/txn-1.txt) | 第 1 批：6 笔交易，发送到 Kafka topic `ft01.txn` |
| [data/txn-2.txt](data/txn-2.txt) | 第 2 批：3 笔交易，在崩溃前发送 |
| [data/txn-3.txt](data/txn-3.txt) | 第 3 批：2 笔交易，在恢复后发送 |

## 关键 SQL（完整版见 [job.sql](job.sql)）

```sql
SET 'execution.checkpointing.interval' = '30s';

SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '10';
SET 'restart-strategy.fixed-delay.delay' = '10 s';

INSERT INTO account_totals
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;
```

- **每 30 秒一次 checkpoint**：每个 checkpoint 都保存到目前为止读到的 Kafka offset，**以及**每个账户的笔数和总额，两者在数据流的同一个位置保存。
- **重启策略**：任务失败时最多重启 10 次，每次间隔 10 秒。每次重启都从最近一个完成的 checkpoint 开始。
- **Upsert sink**（`PRIMARY KEY (acct_no)`）：重启后再写一次的结果，只是覆盖同一个文档。

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

> ⚠️ 第 5 步会停掉 TaskManager，**所有**正在运行的作业都会停掉。请先取消其他作业。

**1. 发送第 1 批并提交作业**

```powershell
docker exec kcat kcat -b broker:9092 -t ft01.txn -P -l "/examples/05. Fault Tolerance & Recovery/01-checkpoint-auto-restart/data/txn-1.txt"
```

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/01-checkpoint-auto-restart/job.sql"
```

**2. 查看结果**

```powershell
'db.getSiblingDB("ft").ft01_account_totals.find().sort({_id:1}).forEach(x => print(x._id+"  count="+x.txn_count+"  total="+x.total_amount))' | docker exec -i mongo mongosh --quiet
```

```
A1001  count=3  total=200.00
A1002  count=2  total=400.00
A1003  count=1  total=75.00
```

**3. 等一个 checkpoint 完成**：Flink UI（<http://localhost:8081>）→ `ft01-checkpoint-auto-restart` → **Checkpoints** 标签页。等到出现一个新完成的 checkpoint，下一个会在 30 秒后。

**4. checkpoint 一完成就发送第 2 批**，然后再执行第 2 步的查询

```powershell
docker exec kcat kcat -b broker:9092 -t ft01.txn -P -l "/examples/05. Fault Tolerance & Recovery/01-checkpoint-auto-restart/data/txn-2.txt"
```

```
A1001  count=4  total=400.00
A1002  count=2  total=400.00
A1003  count=2  total=100.00
A1004  count=1  total=500.00
```

**5. 让 TaskManager 崩溃**，要快，在下一个 checkpoint 之前（距离上一个 30 秒以内）

```powershell
docker compose kill taskmanager
```

最后一个完成的 checkpoint 是在第 2 批**之前**做的。所以第 2 批的结果已经在 MongoDB 里，但不在任何 checkpoint 里。

**6. 在 Flink UI 里观察作业**

- 作业还会显示 `RUNNING` 最多约 50 秒：JobManager 要等这么久收不到心跳，才判定 TaskManager 已经不在了。
- 然后变成 `RESTARTING`。Flink 每 10 秒尝试重启一次，因为没有 TaskManager（没有空闲 slot），每次都失败。**Exceptions** 标签页显示：

```
org.apache.flink.runtime.jobmaster.JobMasterException: TaskManager with id ... is no longer reachable.
... NoResourceAvailableException: Could not acquire the minimum required resources.
```

**7. 重新启动 TaskManager**

```powershell
docker compose start taskmanager
```

大约 30 秒内作业恢复 `RUNNING`。在 **Checkpoints** 标签页 → *Overview* 里，**Latest Restore** 显示它是从哪个 checkpoint 恢复的，例如 `chk-2`。

**8. 再查一次结果**（第 2 步的查询）

```
A1001  count=4  total=400.00
A1002  count=2  total=400.00
A1003  count=2  total=100.00
A1004  count=1  total=500.00
```

和第 4 步一样。中间发生了什么：

1. 作业退回到第 2 批**之前**的 checkpoint：每个账户的笔数和 Kafka offset 都退回到那个位置。
2. source 从 Kafka **再次**读取第 2 批，笔数在 checkpoint 的值上重新累加。
3. 结果再次写入 MongoDB，用相同的值覆盖了文档。

所以第 2 批被 source 处理了两次，但只算了**一次**：A1001 是 `count=4`，不是 5。

**9. 发送第 3 批**，再查一次：作业照常运行。

```powershell
docker exec kcat kcat -b broker:9092 -t ft01.txn -P -l "/examples/05. Fault Tolerance & Recovery/01-checkpoint-auto-restart/data/txn-3.txt"
```

```
A1001  count=4  total=400.00
A1002  count=3  total=500.00
A1003  count=2  total=100.00
A1004  count=2  total=800.00
```

**10. 停止作业**：Flink UI → `ft01-checkpoint-auto-restart` → Cancel Job。

## 要点总结

- Checkpoint 把 **Kafka 里的位置**和**状态**一起保存。故障后两者退回到同一个点，所以状态里每条消息只算一次。
- Checkpoint 之后的消息会被**重放**。sink 必须能承受部分结果再写一次；upsert sink 可以做到。
- 如果在重启次数用完之前（这里是 10 次 × 10 秒）TaskManager 还没回来，作业会变成 `FAILED`。如果作业保留了 checkpoint（见 [case 4](../04-resume-from-checkpoint/README_CN.md)），之后可以手动从最后一个 checkpoint 恢复。
- 不开启 checkpoint 时，Flink 根本不会重启失败的作业（这时默认重启策略是 `none`）。
