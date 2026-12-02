<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05. Fault Tolerance & Recovery（容错与恢复）

[⬆ 返回首页](../README_CN.md)

运行中的 Flink 作业出了问题会怎样，又是怎样恢复到正确结果的。本节包括：从 checkpoint 自动重启、重启策略、计划停机时用 savepoint、JobManager 本身挂掉后怎么恢复、监控一个越来越落后的作业、端到端的 exactly-once 输出，以及幂等写入。case 1 到 5 用的都是同一个简单作业（按账户持续统计交易笔数和总额），这样可以把注意力放在作业周围发生的事情上。

```
测试数据 ─(kcat)─► Kafka topic ─► Flink SQL 作业（有状态）─► MongoDB（数据库 ft）
                                       │
                                       └─ checkpoint / savepoint ─► /tmp/flink-checkpoints、/tmp/flink-savepoints
```

## 7 个 case

| # | 文件夹 | 出了什么问题 | 学什么 |
|---|---|---|---|
| 1 | [01-checkpoint-auto-restart](01-checkpoint-auto-restart/README_CN.md) | TaskManager 崩溃 | Checkpoint、自动重启、重放数据但不重复计数 |
| 2 | [02-restart-strategy](02-restart-strategy/README_CN.md) | 一条坏消息让作业反复失败 | 重启策略、为什么重启解决不了坏数据、用 `TRY_CAST` 做死信集合 |
| 3 | [03-savepoint-stop-resume](03-savepoint-stop-resume/README_CN.md) | 需要停掉作业（比如升级） | 带 savepoint 停止并从它恢复；为什么只有 Kafka offset 不够 |
| 4 | [04-resume-from-checkpoint](04-resume-from-checkpoint/README_CN.md) | JobManager 崩溃，作业没了 | 保留的 checkpoint，以及手动从它恢复 |
| 5 | [05-monitoring-troubleshooting](05-monitoring-troubleshooting/README_CN.md) | 作业在运行，但越来越落后 | Consumer lag、反压、busy 的 task、变慢的 checkpoint；找到瓶颈并修复 |
| 6 | [06-end-to-end-exactly-once](06-end-to-end-exactly-once/README_CN.md) | 崩溃后下游系统收到了重复的记录 | At-least-once 和 exactly-once 的 Kafka sink、Kafka 事务、`read_committed` |
| 7 | [07-idempotent-writes](07-idempotent-writes/README_CN.md) | 崩溃后重新写入的行在 MongoDB 里产生重复 | 幂等写入：为什么由 sink 的 key 决定，哪些 key 可行 |

## 核心概念

| 名词 | 是什么 |
|---|---|
| **状态（State）** | 作业在处理事件之间需要记住的东西，比如每个账户当前的笔数。保存在 TaskManager 里。 |
| **Checkpoint** | Flink 按固定间隔**自动**做的快照：source 读到的 Kafka offset，加上每个算子的状态，在数据流的同一个位置一致地保存下来。用于故障恢复。 |
| **重启策略（Restart strategy）** | 任务失败时 Flink 怎么做：从最近的 checkpoint 重启作业、重启几次、什么时候放弃。 |
| **Savepoint** | 同样的快照，但**手动**触发，用来停止作业、之后再启动（升级、维护、迁移到另一个集群）。 |
| **保留的 checkpoint（Retained checkpoint）** | 作业停止后仍然留在磁盘上的 checkpoint，可以像 savepoint 一样用来恢复。 |
| **高可用（HA）** | 生产环境里，备用 JobManager 配合 ZooKeeper 或 Kubernetes，在 JobManager 故障时自动接管。本地环境没有 HA，所以 case 4 是手动恢复。 |

### 会不会丢数据或重复计数？

故障后，Flink 会把 Kafka offset **和**状态一起退回到同一个 checkpoint，然后重新读取这个 checkpoint 之后的消息。所以状态里每条消息都只算一次。

写到 MongoDB 的结果取决于 sink：MongoDB sink 是 **at least once**（至少一次），重启后部分结果会被再写一遍。case 1 到 5 的作业写入时都带主键（upsert），同样的结果写两次只是用相同的值覆盖同一个文档，最终结果是对的（写入是**幂等**的）。如果 sink 没有主键，或者主键在同一行再处理时会变，就会出现重复：[case 7](07-idempotent-writes/README_CN.md) 演示了这两种情况。

## 参数说明

这些例子在 `job.sql` 开头用 `SET` 为每个作业单独设置参数；只有 checkpoint 目录是整个集群的配置，写在 `docker-compose.yml` 的 `FLINK_PROPERTIES` 里。下面的默认值以 Flink 1.20 为准。

### Checkpoint

| 参数 | 默认值 | 作用 | 本节用到 |
|---|---|---|---|
| `execution.checkpointing.interval` | 无（checkpoint **关闭**） | 每隔多久做一次 checkpoint。即使没有新数据，也会按时触发；只有设置了这个参数才会开启 checkpoint。 | `30s`（case 1、6、7），`10s`（case 2–5） |
| `execution.checkpointing.mode` | `EXACTLY_ONCE` | `EXACTLY_ONCE` 或 `AT_LEAST_ONCE`：恢复后状态里会不会把同一条消息算两次 | 默认 |
| `execution.checkpointing.timeout` | `10 min` | 超过这个时间还没完成的 checkpoint 会被丢弃，算作失败 | 默认 |
| `execution.checkpointing.min-pause` | `0 ms` | 上一次 checkpoint 结束到下一次开始之间至少间隔多久，让慢的 checkpoint 之间留出处理数据的时间 | 默认 |
| `execution.checkpointing.max-concurrent-checkpoints` | `1` | 同时最多有几个 checkpoint 在进行。为 1 时，下一个要等当前这个完成后才开始。 | 默认 |
| `execution.checkpointing.tolerable-failed-checkpoints` | `0` | 连续失败几次 checkpoint 还能容忍，超过后作业本身失败 | 默认 |
| `execution.checkpointing.externalized-checkpoint-retention` | `NO_EXTERNALIZED_CHECKPOINTS` | 作业结束后是否保留 checkpoint：`RETAIN_ON_CANCELLATION` 保留，`DELETE_ON_CANCELLATION` 在取消时删除 | `RETAIN_ON_CANCELLATION`（case 4） |
| `execution.checkpointing.num-retained` | `1` | 磁盘上保留几个已完成的 checkpoint；旧的会被删掉，所以目录里只有最新的 `chk-<n>` | 默认 |
| `execution.checkpointing.dir`（旧名称：`state.checkpoints.dir`） | 无 | checkpoint 写到哪里，路径是 `<dir>/<作业 ID>/chk-<n>`。JobManager 和每个 TaskManager 都必须能访问。 | `file:///tmp/flink-checkpoints`（集群配置） |

想看 checkpoint 的运行情况，在 Flink UI 里打开作业，看 **Checkpoints → History**：每个间隔会多一条记录，带耗时和大小。

### 重启策略

任务失败时 Flink 怎么做。每次重启都会退回到最近一个完成的 checkpoint。

| `restart-strategy.type` | 行为 | 相关参数（默认值） |
|---|---|---|
| `fixed-delay` | 最多重启 N 次，每次之间等待固定时间；用完后作业失败 | `restart-strategy.fixed-delay.attempts`（`1`）、`restart-strategy.fixed-delay.delay`（`1 s`） |
| `exponential-delay` | 一直重启，每失败一次等得更久（大约 1 s、1.5 s、2.25 s……直到上限）。**开启 checkpoint 时的默认值。** | `restart-strategy.exponential-delay.initial-backoff`（`1 s`）、`.max-backoff`（`1 min`）、`.backoff-multiplier`（`1.5`）、`.jitter-factor`（`0.1`）、`.reset-backoff-threshold`（`1 h`：这么久没有失败，等待时间就从初始值重新开始）、`.attempts-before-reset-backoff`（无限） |
| `failure-rate` | 一直重启，但在一段时间内失败次数太多就让作业失败 | `restart-strategy.failure-rate.max-failures-per-interval`（`1`）、`.failure-rate-interval`（`1 min`）、`.delay`（`1 s`） |
| `none`（也可以写 `disable`、`off`） | 不重启，作业直接失败。**没有开启 checkpoint 时的默认值。** | |

Case 1 和 2 用的是 `fixed-delay`：

```sql
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '3';
SET 'restart-strategy.fixed-delay.delay' = '5 s';
```

JobManager 日志里能看到作业的每一次状态变化，作业结束后也能看：

```powershell
docker compose logs jobmanager | Select-String "switched from state"
```

用上面的设置，再遇到一条每次都会出错的消息（case 2），作业会经历 `RUNNING → RESTARTING`，等 5 秒，`RESTARTING → RUNNING`，这样 3 次，最后 `RUNNING → FAILING → FAILED`。

### Savepoint

| 操作 | 命令 |
|---|---|
| 做 savepoint 并停止作业 | `docker compose exec jobmanager ./bin/flink stop --savepointPath file:///tmp/flink-savepoints <作业 ID>` |
| 做 savepoint，作业继续运行 | `docker compose exec jobmanager ./bin/flink savepoint <作业 ID> file:///tmp/flink-savepoints` |
| 从 savepoint（或保留的 checkpoint）启动作业 | `docker compose run --rm sql-client bin/sql-client.sh -D "execution.savepoint.path=<路径>" -f <job.sql>` |

- 这些例子用的是 `execution.savepoint.path`；Flink 1.20 也支持新名称 `execution.state-recovery.path`。在 PowerShell 里，`-D` 后面的值要保留引号。
- `execution.state-recovery.ignore-unclaimed-state`（默认 `false`）：如果新作业里已经没有对应的算子来接收 savepoint 里的某些状态（比如改了查询），作业会启动失败；设为 `true` 时会丢掉这部分状态继续启动。
- 在 Flink UI 里点 *Cancel Job*（或者用 `flink cancel`）停止作业时，**不会**做 savepoint。

### Kafka source：从哪里开始读

| 参数 | 作用 | 本节用到 |
|---|---|---|
| `properties.group.id` | Kafka consumer group。每次 checkpoint 完成后，Flink 把读到的 offset 提交到这个 group 下。 | `ft01` … `ft07` |
| `scan.startup.mode` | **全新启动**的作业从哪里读：`group-offsets`（默认：这个 group 已提交的 offset）、`earliest-offset`、`latest-offset`、`timestamp`、`specific-offsets` | `earliest-offset`（case 1、2、6、7），`group-offsets`（case 3、4、5） |
| `properties.auto.offset.reset` | 配合 `group-offsets`：group 还没有提交过 offset 时从哪里开始。`earliest` = 从第一条消息开始。 | `earliest`（case 3、4、5） |

查看一个 group 提交到了哪里（`LAG` = 还没读的消息数）：

```powershell
docker exec broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group ft03
```

### 到底从哪里开始？

| 作业怎么启动 | Kafka offset 来自 | 状态 |
|---|---|---|
| 失败后自动重启 | 最近的 checkpoint | 来自最近的 checkpoint |
| 提交时带 `execution.savepoint.path` | 指定的 savepoint 或 checkpoint | 来自指定的 savepoint 或 checkpoint |
| 提交时不带（全新启动） | `scan.startup.mode`（以及 group 已提交的 offset） | **空的** |

作业从快照恢复时，`scan.startup.mode` 不起作用。所以 case 3 说明只有正确的 offset 不够：全新启动会从已提交的 offset 接着读，但累计值从 0 开始重新算。

## 开始之前

环境需要已经启动，见首页的[安装](../README_CN.md#安装)。所有命令都在 **Windows PowerShell**（不是 cmd）里执行，位置是 **examples 文件夹**（包含 `docker-compose.yml` 的目录）。

**Checkpoint 存在哪里**：`docker-compose.yml` 里，JobManager 和 TaskManager 共用一个挂载在 `/tmp` 的 Docker volume，`state.checkpoints.dir` 是 `file:///tmp/flink-checkpoints`。两个进程必须能看到同一个目录；生产环境里一般是 HDFS、S3 或其他共享文件系统。

> ⚠️ case 1、4、6、7 会停掉 TaskManager 或 JobManager，集群上**其他所有作业**也会一起停掉。请先取消其他作业。

## 输出：MongoDB 数据库 `ft`

| Case | Topic | 集合 |
|---|---|---|
| 01 | `ft01.txn` | `ft01_account_totals` |
| 02 | `ft02.txn` | `ft02_account_totals`、`ft02_account_totals_fixed`、`ft02_bad_txn` |
| 03 | `ft03.txn` | `ft03_account_totals` |
| 04 | `ft04.txn` | `ft04_account_totals` |
| 05 | `ft05.txn` | `ft05_account_totals` |
| 06 | `ft06.txn`；输出 topic `ft06.txn-checked-alo`、`ft06.txn-checked-eo` | 无（输出写到 Kafka） |
| 07 | `ft07.txn` | `ft07_txn_append`、`ft07_txn_upsert`、`ft07_txn_uuid_key` |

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
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic ft01.txn --if-exists
```

case 6 还有两个输出 topic：`ft06.txn-checked-alo` 和 `ft06.txn-checked-eo`，用同样的方法删除。case 5 在删除 `ft05.txn` 之前，还要先取消生成器作业 `ft05-generator`。

```powershell
'db.getSiblingDB("ft").getCollectionNames().filter(n => n.startsWith("ft01")).forEach(n => db.getSiblingDB("ft")[n].drop())' | docker exec -i mongo mongosh --quiet
```

case 3、4、5 会为它们的 consumer group 提交 Kafka offset，也要删掉这个 group，作业才会从头开始读：

```powershell
docker exec broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --delete --group ft03
```
