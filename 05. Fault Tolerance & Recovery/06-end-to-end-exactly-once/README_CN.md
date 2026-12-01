<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05-06 端到端 exactly-once

[⬆ 返回首页](../../README_CN.md) | [05. Fault Tolerance & Recovery](../README_CN.md)

**场景**：一个作业检查交易，加上 `large_txn`（大额交易）标记后写到 Kafka topic，给下游系统用（比如告警服务）。TaskManager 崩溃之后，下游系统会不会把一些交易**收到两次**？作业把同样的输出写两份，一份 **at-least-once**，一份 **exactly-once**，可以直接对比。

```
                 ┌─► ft06.txn-checked-alo   at-least-once：故障后会有重复
ft06.txn ─► Flink┤
                 └─► ft06.txn-checked-eo    exactly-once：Kafka 事务，没有重复
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业：一个 source，两个投递保证不同的 Kafka sink |
| [data/txn-1.txt](data/txn-1.txt) | 第一批：E01 到 E05 |
| [data/txn-2.txt](data/txn-2.txt) | 第二批：E06 到 E08，在崩溃前发送 |

## “端到端”是什么意思

Checkpoint（[05-01](../01-checkpoint-auto-restart/README_CN.md)）保证的是**状态**的 exactly-once：故障后，Kafka offset 和状态退回到同一个 checkpoint，每条消息只算一次。但从那个 checkpoint 之后**已经发出作业**的记录收不回来了，重启后还会再发一次。下游会不会看到两次，取决于 sink：

| Sink | 保证 | 故障后的结果 |
|---|---|---|
| Kafka，`'sink.delivery-guarantee' = 'at-least-once'` | 至少一次 | 上次 checkpoint 之后的记录会出现**两次** |
| Kafka，`'sink.delivery-guarantee' = 'exactly-once'` | 恰好一次 | 对用 `read_committed` 读取的消费者，每条记录只出现一次 |
| 有主键的 MongoDB（其他所有例子） | 至少一次（connector 不支持 exactly-once） | 同一个文档再写一次，就是用相同的值覆盖：**结果**是对的（幂等写入） |
| 没有主键的 MongoDB（追加写入） | 至少一次 | 会有重复的文档 |

## exactly-once 的 Kafka sink 是怎么工作的

```
checkpoint 2 ─────────────────────────── checkpoint 3 ──────────────
   │ 提交事务 2                              │ 提交事务 3
   │ 开始事务 3                              │ 开始事务 4
   │ E06、E07、E08 写在事务 3 里（read_committed 的消费者还看不到）
```

- 记录会马上写进 Kafka，但写在一个 **Kafka 事务**里。
- **checkpoint 完成时才提交**这个事务。到那时，`read_committed` 的消费者才能看到这些记录。
- 如果在这之前作业失败，作业重启时会**回滚（abort）**这个事务。这些记录还留在日志里，但 `read_committed` 的消费者会跳过它们。然后作业从 checkpoint 重新处理这些消息，写进一个新的事务。

## 关键 SQL（完整版见 [job.sql](job.sql)）

```sql
-- (1) At-least-once
  'sink.delivery-guarantee' = 'at-least-once'

-- (2) Exactly-once
  'sink.delivery-guarantee'           = 'exactly-once',
  'sink.transactional-id-prefix'      = 'ft06-eo',
  'properties.transaction.timeout.ms' = '900000'
```

| 选项 | 为什么 |
|---|---|
| `sink.transactional-id-prefix` | Kafka 用 ID 区分事务，Flink 用这个前缀生成事务 ID。写同一个 Kafka 集群的每个作业要用不同的前缀。 |
| `properties.transaction.timeout.ms` | Kafka 保留一个未提交事务的最长时间，超过就回滚。Kafka broker 最多允许 `transaction.max.timeout.ms`（默认 15 分钟），而 Flink sink 默认要求的时间比这个长。这一点实际测试过：去掉这一行，作业会反复失败，报错 *The transaction timeout is larger than the maximum value allowed by the broker (as configured by transaction.max.timeout.ms)*。它还必须比两次 checkpoint 之间（包括重启）的最长时间更长，否则 Kafka 会回滚 Flink 还准备提交的事务。 |

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

> ⚠️ 第 5 步会停掉 TaskManager，**所有**正在运行的作业都会停掉。请先取消其他作业。

**1. 发第一批，提交作业**

```powershell
docker exec kcat kcat -b broker:9092 -t ft06.txn -P -l "/examples/05. Fault Tolerance & Recovery/06-end-to-end-exactly-once/data/txn-1.txt"
```

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/06-end-to-end-exactly-once/job.sql"
```

**2. 等一个 checkpoint**：Flink UI（<http://localhost:8081>）→ `ft06-end-to-end-exactly-once` → **Checkpoints** 标签页，等到有一个完成的 checkpoint（最多 30 秒）。

**3. 读输出 topic**（排序后重复的记录会挨在一起）

At-least-once：

```powershell
docker exec kcat kcat -b broker:9092 -t ft06.txn-checked-alo -C -e -q -o beginning -f '%s\n' | Sort-Object
```

Exactly-once，按下游消费者应有的方式读（`read_committed`）：

```powershell
docker exec kcat kcat -b broker:9092 -t ft06.txn-checked-eo -C -e -q -o beginning -f '%s\n' -X isolation.level=read_committed | Sort-Object
```

Exactly-once，连未提交和已回滚事务里的记录一起读（`read_uncommitted`）：

```powershell
docker exec kcat kcat -b broker:9092 -t ft06.txn-checked-eo -C -e -q -o beginning -f '%s\n' -X isolation.level=read_uncommitted | Sort-Object
```

三个命令都显示同样的 5 条：

```
{"txn_id":"E01","acct_no":"A1001","amount":120,"large_txn":false}
{"txn_id":"E02","acct_no":"A1002","amount":15000,"large_txn":true}
{"txn_id":"E03","acct_no":"A1001","amount":80,"large_txn":false}
{"txn_id":"E04","acct_no":"A1003","amount":2500,"large_txn":false}
{"txn_id":"E05","acct_no":"A1002","amount":40,"large_txn":false}
```

**4. 下一个 checkpoint 一完成，就发第二批**，然后再执行第 3 步的三个命令

```powershell
docker exec kcat kcat -b broker:9092 -t ft06.txn -P -l "/examples/05. Fault Tolerance & Recovery/06-end-to-end-exactly-once/data/txn-2.txt"
```

| Topic，读取方式 | 记录 | |
|---|---|---|
| `ft06.txn-checked-alo` | E01–E08 | 马上写入 |
| `ft06.txn-checked-eo`，`read_committed` | E01–E05 | E06–E08 在一个还没提交的事务里 |
| `ft06.txn-checked-eo`，`read_uncommitted` | E01–E08 | 能看到未提交的事务 |

这就是 exactly-once 的代价：输出要等 checkpoint 完成才可见，最多晚一个 checkpoint 间隔（这里是 30 秒）。

**5. 让 TaskManager 崩溃**，要快，在下一个 checkpoint 之前

```powershell
docker compose kill taskmanager
```

最后一个完成的 checkpoint 是在第二批**之前**做的。装着 E06–E08 的事务 3 还没提交。

**6. 重新启动 TaskManager**

```powershell
docker compose start taskmanager
```

等作业重新变成 `RUNNING`，并且完成了一个**新的** checkpoint：Checkpoints 标签页的 *Overview* 里，**Latest Restore** 显示它是从哪个 checkpoint 恢复的；**History** 里能看到一个更新的、已完成的 checkpoint。测试时大约用了 30 秒。

**7. 再读一次输出 topic**（第 3 步的三个命令）

At-least-once：E06、E07、E08 都出现了**两次**：

```
{"txn_id":"E01","acct_no":"A1001","amount":120,"large_txn":false}
{"txn_id":"E02","acct_no":"A1002","amount":15000,"large_txn":true}
{"txn_id":"E03","acct_no":"A1001","amount":80,"large_txn":false}
{"txn_id":"E04","acct_no":"A1003","amount":2500,"large_txn":false}
{"txn_id":"E05","acct_no":"A1002","amount":40,"large_txn":false}
{"txn_id":"E06","acct_no":"A1003","amount":12000,"large_txn":true}
{"txn_id":"E06","acct_no":"A1003","amount":12000,"large_txn":true}
{"txn_id":"E07","acct_no":"A1001","amount":60,"large_txn":false}
{"txn_id":"E07","acct_no":"A1001","amount":60,"large_txn":false}
{"txn_id":"E08","acct_no":"A1004","amount":500,"large_txn":false}
{"txn_id":"E08","acct_no":"A1004","amount":500,"large_txn":false}
```

Exactly-once，`read_committed`：每笔交易**只有一次**：

```
{"txn_id":"E01","acct_no":"A1001","amount":120,"large_txn":false}
{"txn_id":"E02","acct_no":"A1002","amount":15000,"large_txn":true}
{"txn_id":"E03","acct_no":"A1001","amount":80,"large_txn":false}
{"txn_id":"E04","acct_no":"A1003","amount":2500,"large_txn":false}
{"txn_id":"E05","acct_no":"A1002","amount":40,"large_txn":false}
{"txn_id":"E06","acct_no":"A1003","amount":12000,"large_txn":true}
{"txn_id":"E07","acct_no":"A1001","amount":60,"large_txn":false}
{"txn_id":"E08","acct_no":"A1004","amount":500,"large_txn":false}
```

Exactly-once，`read_uncommitted`：和 at-least-once 一样是 11 条。被回滚的事务 3 还留在 topic 里，只是 `read_committed` 的消费者会跳过它。

发生了什么：作业退回到第二批之前的 checkpoint，从 Kafka 重新读了 E06–E08。at-least-once 的 sink 之前已经发过它们，所以又发了一次。exactly-once 的 sink 之前是在事务 3 里发的，事务 3 被回滚了，所以只有第二份（在新的事务里）被提交。

**8. 停止作业**：Flink UI → `ft06-end-to-end-exactly-once` → Cancel Job

## 下游消费者必须读已提交的数据

只有用 `isolation.level = read_committed` 读取的消费者，才能享受 exactly-once：

| 客户端 | `isolation.level` 默认值 |
|---|---|
| kcat 和其他基于 librdkafka 的客户端 | `read_committed` |
| Java Kafka consumer（`KafkaConsumer`） | **`read_uncommitted`**：会看到被回滚的记录，也就是那些重复 |
| Flink Kafka source | **`read_uncommitted`**，除非表里设置 `'properties.isolation.level' = 'read_committed'` |

Flink 这一行是用第 7 步之后的 topic 实际测试的：Flink SQL 查询在默认设置下数到 **11** 条，设置 `read_committed` 后是 **8** 条。

所以读这个 topic 的一方，包括另一个 Flink 作业，也必须设置 `read_committed`。这一点要作为 topic 约定的一部分，和下游团队讲清楚。

## 用哪一种

| | At-least-once + 幂等 sink | Exactly-once（Kafka 事务） |
|---|---|---|
| 故障后的重复 | 被覆盖掉（MongoDB 按 key upsert） | 没有，对 `read_committed` 的消费者而言 |
| 输出的延迟 | 立即 | 最多一个 checkpoint 间隔 |
| 对消费者的要求 | 没有 | `read_committed` |
| 常见用法 | 按 key 写数据库（这里其他所有例子） | Kafka 到 Kafka 的管道，每个事件必须恰好到达一次，比如触发付款或告警的事件 |

## 要点总结

- Checkpoint 保证**状态**的 exactly-once。端到端的 exactly-once 还需要 sink 能**覆盖**（按 key 幂等写入），或者**跟着 checkpoint 一起提交**（事务）。
- At-least-once 的 Kafka sink 在故障后会产生重复：测试中 E06–E08 各出现两次。
- Exactly-once 的 Kafka sink 跟着每个 checkpoint 提交：没有重复，但输出最多延迟一个 checkpoint 间隔，而且消费者必须用 `read_committed`。
- `properties.transaction.timeout.ms` 要设成 15 分钟以内（或者调大 broker 的上限），每个作业用唯一的 `sink.transactional-id-prefix`。
