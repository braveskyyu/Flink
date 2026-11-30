<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05. Fault Tolerance & Recovery（容错与恢复）

[⬆ 返回首页](../README_CN.md)

运行中的 Flink 作业出了问题会怎样，又是怎样恢复到正确结果的。本节包括：从 checkpoint 自动重启、重启策略、计划停机时用 savepoint，以及 JobManager 本身挂掉后怎么恢复。4 个 case 用的都是同一个简单作业（按账户持续统计交易笔数和总额），这样可以把注意力放在作业周围发生的事情上。

```
测试数据 ─(kcat)─► Kafka topic ─► Flink SQL 作业（有状态）─► MongoDB（数据库 ft）
                                       │
                                       └─ checkpoint / savepoint ─► /tmp/flink-checkpoints、/tmp/flink-savepoints
```

## 4 个 case

| # | 文件夹 | 出了什么问题 | 学什么 |
|---|---|---|---|
| 1 | [01-checkpoint-auto-restart](01-checkpoint-auto-restart/README_CN.md) | TaskManager 崩溃 | Checkpoint、自动重启、重放数据但不重复计数 |
| 2 | [02-restart-strategy](02-restart-strategy/README_CN.md) | 一条坏消息让作业反复失败 | 重启策略、为什么重启解决不了坏数据、用 `TRY_CAST` 做死信集合 |
| 3 | [03-savepoint-stop-resume](03-savepoint-stop-resume/README_CN.md) | 需要停掉作业（比如升级） | 带 savepoint 停止并从它恢复；为什么只有 Kafka offset 不够 |
| 4 | [04-resume-from-checkpoint](04-resume-from-checkpoint/README_CN.md) | JobManager 崩溃，作业没了 | 保留的 checkpoint，以及手动从它恢复 |

**建议顺序**：1 → 2 → 3 → 4。

## 核心概念

| 名词 | 是什么 |
|---|---|
| **状态（State）** | 作业在处理事件之间需要记住的东西，比如每个账户当前的笔数。保存在 TaskManager 里。 |
| **Checkpoint** | Flink 按固定间隔**自动**做的快照：source 读到的 Kafka offset，加上每个算子的状态，在数据流的同一个位置一致地保存下来。用于故障恢复。 |
| **重启策略（Restart strategy）** | 任务失败时 Flink 怎么做：从最近的 checkpoint 重启作业、重启几次、什么时候放弃。 |
| **Savepoint** | 同样的快照，但由**你主动**触发，用来停止作业、之后再启动（升级、维护、迁移到另一个集群）。 |
| **保留的 checkpoint（Retained checkpoint）** | 作业停止后仍然留在磁盘上的 checkpoint，可以像 savepoint 一样用来恢复。 |
| **高可用（HA）** | 生产环境里，备用 JobManager 配合 ZooKeeper 或 Kubernetes，在 JobManager 故障时自动接管。本地环境没有 HA，所以 case 4 是手动恢复。 |

### 重启策略

| 策略 | 行为 |
|---|---|
| `fixed-delay` | 最多重启 N 次，每次之间等待固定时间（case 1 和 2 用的就是它） |
| `exponential-delay` | 每失败一次就等得更久，直到上限。开启 checkpoint 时的默认值。 |
| `failure-rate` | 一直重启，但在一段时间内失败次数太多就放弃 |
| `none` | 不重启，作业直接失败。**没有**开启 checkpoint 时的默认值。 |

在 `job.sql` 里设置，例如：

```sql
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '3';
SET 'restart-strategy.fixed-delay.delay' = '5 s';
```

### 会不会丢数据或重复计数？

故障后，Flink 会把 Kafka offset **和**状态一起退回到同一个 checkpoint，然后重新读取这个 checkpoint 之后的消息。所以状态里每条消息都只算一次。

写到 MongoDB 的结果取决于 sink：MongoDB sink 是 **at least once**（至少一次），重启后部分结果会被再写一遍。这里所有作业写入时都带主键（upsert），同样的结果写两次只是用相同的值覆盖同一个文档，最终结果是对的。如果 sink 只追加数据（没有主键），就可能出现重复。

## 开始之前

环境需要已经启动，见首页的[安装](../README_CN.md#安装)。所有命令都在 **examples 文件夹**（包含 `docker-compose.yml` 的目录）执行。

**Checkpoint 存在哪里**：`docker-compose.yml` 里，JobManager 和 TaskManager 共用一个挂载在 `/tmp` 的 Docker volume，`state.checkpoints.dir` 是 `file:///tmp/flink-checkpoints`。两个进程必须能看到同一个目录；生产环境里一般是 HDFS、S3 或其他共享文件系统。

> ⚠️ Case 1 和 4 会停掉 TaskManager 或 JobManager，集群上**其他所有作业**也会一起停掉。请先取消其他作业。

## 输出：MongoDB 数据库 `ft`

| Case | Topic | 集合 |
|---|---|---|
| 01 | `ft01.txn` | `ft01_account_totals` |
| 02 | `ft02.txn` | `ft02_account_totals`、`ft02_account_totals_fixed`、`ft02_bad_txn` |
| 03 | `ft03.txn` | `ft03_account_totals` |
| 04 | `ft04.txn` | `ft04_account_totals` |

每个集合里每个账户一个文档，账号就是文档的 `_id`。

## 常用命令

查看正在运行的作业和它们的 ID（`WARNING: Unknown module` 那几行可以忽略）：

```powershell
docker compose exec jobmanager ./bin/flink list -r
```

在 Flink UI（<http://localhost:8081>）里打开作业，看这两个标签页：

- **Checkpoints**：已完成的 checkpoint；*Overview* 里的 **Latest Restore** 显示作业是从哪个 checkpoint 或 savepoint 恢复的
- **Exceptions**：每一次失败和它的根本原因

## 重新运行一个 case（清空数据）

先停掉作业，再删掉这个 case 的 topic 和集合（把 `ft01` 换成对应的 case 编号）：

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic ft01.txn
```

```powershell
'db.getSiblingDB("ft").getCollectionNames().filter(n => n.startsWith("ft01")).forEach(n => db.getSiblingDB("ft")[n].drop())' | docker exec -i mongo mongosh --quiet
```

Case 3 和 4 会为它们的 consumer group 提交 Kafka offset，也要删掉这个 group，作业才会从头开始读：

```powershell
docker exec broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --delete --group ft03
```
