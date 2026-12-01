<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05-04 JobManager 崩溃后从保留的 checkpoint 恢复

[⬆ 返回首页](../../README_CN.md) | [05. Fault Tolerance & Recovery](../README_CN.md)

**场景**：JobManager 崩溃了。本地集群没有高可用（HA），所以 JobManager 重新启动后，作业就直接没了。但它最后一个 checkpoint 还在磁盘上，可以手动从它恢复作业，统计结果不会丢。

```
ft04.txn ─► GROUP BY acct_no（状态）─► ft.ft04_account_totals
                    │
                    └─ 每 10 秒一次 checkpoint ─► /tmp/flink-checkpoints/<作业 ID>/chk-<n> ─► 从它恢复
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业，取消作业时保留 checkpoint |
| [data/txn-1.txt](data/txn-1.txt) | 第 1 批：4 笔交易，崩溃前发送到 Kafka topic `ft04.txn` |
| [data/txn-2.txt](data/txn-2.txt) | 第 2 批：3 笔交易，在作业不存在期间发送 |

## 关键 SQL（完整版见 [job.sql](job.sql)）

```sql
SET 'execution.checkpointing.interval' = '10s';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
```

- 默认情况下，作业被取消时 Flink 会删除它的 checkpoint。`RETAIN_ON_CANCELLATION` 会保留最后一个，可以像 savepoint 一样用来恢复。
- JobManager **崩溃**时没有任何清理动作，所以 checkpoint 文件本来就会留在磁盘上。

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

> ⚠️ 第 3 步会停掉 JobManager，**所有**正在运行的作业都会结束。请先取消其他作业。

**1. 发送第 1 批并提交作业**

```powershell
docker exec kcat kcat -b broker:9092 -t ft04.txn -P -l "/examples/05. Fault Tolerance & Recovery/04-resume-from-checkpoint/data/txn-1.txt"
```

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/04-resume-from-checkpoint/job.sql"
```

**2. 查看结果，并等一个 checkpoint 完成**（Flink UI → `ft04-resume-from-checkpoint` → **Checkpoints**；每 10 秒完成一个）

```powershell
'db.getSiblingDB("ft").ft04_account_totals.find().sort({_id:1}).forEach(x => print(x._id+"  count="+x.txn_count+"  total="+x.total_amount))' | docker exec -i mongo mongosh --quiet
```

```
A1001  count=2  total=150.00
A1002  count=1  total=250.00
A1003  count=1  total=75.00
```

**3. 让 JobManager 崩溃，然后重新启动它**

```powershell
docker compose kill jobmanager
```

```powershell
docker compose start jobmanager
```

大约一分钟内 Flink UI 会恢复，TaskManager 也重新注册上来，但**作业列表是空的**。没有 HA 的话，新的 JobManager 完全不知道之前那个作业。

**4. 找到最新的 checkpoint**

```powershell
docker compose exec jobmanager sh -c "ls -dt /tmp/flink-checkpoints/*/chk-* | head -1"
```

```
/tmp/flink-checkpoints/f88867ee3015993c7aad3493b3309da6/chk-2
```

文件夹名是之前那个作业的 ID，`chk-2` 是第 2 个 checkpoint。这条命令显示的是所有作业里最近写入的 checkpoint，请确认作业 ID 和你在 Flink UI 里看到的一致。

**5. 在作业不存在期间发送第 2 批**

```powershell
docker exec kcat kcat -b broker:9092 -t ft04.txn -P -l "/examples/05. Fault Tolerance & Recovery/04-resume-from-checkpoint/data/txn-2.txt"
```

**6. 从 checkpoint 恢复**（换成你在第 4 步拿到的路径，前面加上 `file:`）

```powershell
docker compose run --rm sql-client bin/sql-client.sh -D "execution.savepoint.path=file:/tmp/flink-checkpoints/f88867ee3015993c7aad3493b3309da6/chk-2" -f "/examples/05. Fault Tolerance & Recovery/04-resume-from-checkpoint/job.sql"
```

这个选项叫 `execution.savepoint.path`，但它也接受保留下来的 checkpoint。`-D` 后面的值要保留引号。

执行第 2 步的查询：

```
A1001  count=3  total=350.00
A1002  count=1  total=250.00
A1003  count=2  total=100.00
A1004  count=1  total=500.00
```

第 1 批的统计从 checkpoint 恢复回来了，第 2 批在此基础上继续累加。

**7. 取消作业，确认 checkpoint 被保留**

Flink UI → `ft04-resume-from-checkpoint` → Cancel Job，然后再执行一次第 4 步的命令。现在显示的是新作业 ID 下的一个 checkpoint：因为设置了 `RETAIN_ON_CANCELLATION`，它没有被删除，作业还可以再次从它恢复。

## 要点总结

| 故障 | 谁来恢复作业 | Case |
|---|---|---|
| 某个 task 或 TaskManager 失败 | Flink 自动从最近的 checkpoint 恢复 | [01](../01-checkpoint-auto-restart/README_CN.md) |
| JobManager 失败，**有** HA | Flink 自动恢复：备用 JobManager 接管，并从最近的 checkpoint 恢复各个作业 | （需要 ZooKeeper 或 Kubernetes） |
| JobManager 失败，**没有** HA | 你手动从保留的 checkpoint 恢复 | 04 |
| 计划内停机 | 你从 savepoint 恢复 | [03](../03-savepoint-stop-resume/README_CN.md) |

生产环境里，JobManager 应该开启 HA，checkpoint 放在共享存储上（HDFS、S3、NFS）。这样 JobManager 故障也能像 TaskManager 故障一样自动处理。保留的 checkpoint 仍然可以作为最后的保底手段。
