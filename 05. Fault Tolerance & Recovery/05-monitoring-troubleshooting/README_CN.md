<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05-05 监控和排查

[⬆ 返回首页](../../README_CN.md) | [05. Fault Tolerance & Recovery](../README_CN.md)

**场景**：交易以每秒 5,000 笔的速度到达。一个作业在 MongoDB 里维护每个账户的累计笔数和金额。作业状态是 `RUNNING`，也没有报错，但 MongoDB 里的统计越来越落后。这个 case 演示怎样发现它**落后了**，找出瓶颈**在哪里**、**为什么**，修好它，并确认作业已经追上。

```
generate.sql ─(5,000/秒)─► ft05.txn ─► Source ─► GROUP BY acct_no ─► MongoDB  ft.ft05_account_totals
                                          │              │
                               Backpressured: 99%    Busy: 100%   ← 瓶颈
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [generate.sql](generate.sql) | 测试数据：一个 Flink 作业，用内置的 `datagen` connector 每秒往 `ft05.txn` 写 5,000 笔随机交易，直到被取消为止 |
| [job.sql](job.sql) | 故意带了一个性能问题的作业 |
| [job-fixed.sql](job-fixed.sql) | 修好问题的同一个作业 |

## 看哪里

| 问题 | 看哪里 |
|---|---|
| 作业跟得上吗？ | **Consumer lag**：Kafka 里作业还没读的消息数。用 `kafka-consumer-groups.sh --describe`，或者 Kafka UI → Consumers |
| 哪个 task 是瓶颈？ | Flink UI → 作业 → 作业图里的方框：**Backpressured** 和 **Busy** |
| 处理速度多快？ | Flink UI → 点方框 → **Metrics** 标签页，或者 REST API |
| checkpoint 正常吗？ | Flink UI → 作业 → **Checkpoints** → History：耗时、大小、失败次数 |
| 为什么失败或重启？ | Flink UI → 作业 → **Exceptions**（[05-02](../02-restart-strategy/README_CN.md)） |
| 为什么窗口没有结果？ | Flink UI → 点方框 → **Watermarks**（[04-10](../../04.%20Aggregations/10-watermark-late-data/README_CN.md)） |
| 其他问题 | TaskManager 日志：Flink UI → Task Managers → Logs，或者 `docker compose logs taskmanager` |

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

> ⚠️ 这个 case 大约 10 分钟内会占用 3 个 task slot 中的 2 个；生成器会一直往 Kafka 写数据，直到被取消为止（第 9 步）。

**1. 创建 topic，启动生成器**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ft05.txn --partitions 3
```

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/05-monitoring-troubleshooting/generate.sql"
```

**2. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/05-monitoring-troubleshooting/job.sql"
```

**3. 现象：consumer lag 一直在涨**

隔一分钟左右执行几次：

```powershell
docker exec broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group ft05
```

启动后大约 1.5 分钟：

```
Consumer group 'ft05' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
ft05            ft05.txn        0          72447           178102          105655          -               -               -
ft05            ft05.txn        2          75764           199280          123516          -               -               -
ft05            ft05.txn        1          70249           187618          117369          -               -               -
```

大约一分钟后：

```
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
ft05            ft05.txn        0          117954          286228          168274          -               -               -
ft05            ft05.txn        2          106691          309473          202782          -               -               -
ft05            ft05.txn        1          106024          294299          188275          -               -               -
```

| 列 | 含义 |
|---|---|
| `CURRENT-OFFSET` | 作业读到哪里了（上一次 checkpoint 提交的位置） |
| `LOG-END-OFFSET` | 分区里一共有多少条消息 |
| `LAG` | 两者之差：还没处理的消息数 |

一分钟左右，总 lag 从 346,540 涨到了 559,331：作业处理的比进来的少，所以越落越远。

*Consumer group 'ft05' has no active members* 对 Flink 来说是正常的：Flink 直接读取分区，consumer group 只用来保存 offset。

同样的数字在 Kafka UI（<http://localhost:8080>）→ **Consumers** → `ft05` → *Total lag* 里也能看到。那里的 *State* 是 `EMPTY`、*Members* 是 `0`，原因相同。

关于这个 lag 要知道两点：

- Flink **只在 checkpoint 完成时**才把 offset 提交给 Kafka（这里是每 10 秒）。不开 checkpoint，就根本看不到 lag。
- 所以即使作业完全正常，lag 也可能高达 *每秒消息数 × checkpoint 间隔*（这里最多 50,000）。要看的是 lag **是否一直在涨**。

**4. 找瓶颈**：Flink UI（<http://localhost:8081>）→ `ft05-monitoring`

作业图里有两个方框（两个 **task**：中间没有 shuffle 的算子会合并在同一个 task 里运行）：

| 方框 | Backpressured (max) | Busy (max) |
|---|---|---|
| `Source: txn[1] -> Calc[2]` | **99–100%** | 0–1% |
| `GroupAggregate[4] -> ConstraintEnforcer[5] -> account_totals[5]: Writer` | 0% | **100%** |

- **Busy**：task 在处理数据的时间占比。
- **Backpressured**（反压）：task 的输出发不出去的时间占比，因为下游 task 接收得不够快。

从 source 往 sink 方向看：**瓶颈是第一个 busy、但没有被反压的 task。** 这里 source 并不慢，它是在等聚合和写 MongoDB 的那个 task，而那个 task 一直在忙。

想按每个并行实例看：点方框 → **BackPressure** 标签页。

**5. 看处理速度**（可选）

点方框 → **Metrics** 标签页 → *Add metric* → 比如 `numRecordsInPerSecond`。用 REST API 也能拿到同样的数字，监控工具用的也是它：

```powershell
$job = (Invoke-RestMethod http://localhost:8081/jobs/overview).jobs | Where-Object { $_.name -eq 'ft05-monitoring' -and $_.state -eq 'RUNNING' }
foreach ($v in (Invoke-RestMethod "http://localhost:8081/jobs/$($job.jid)").vertices) { $m = @{}; foreach ($x in (Invoke-RestMethod "http://localhost:8081/jobs/$($job.jid)/vertices/$($v.id)/subtasks/metrics?get=busyTimeMsPerSecond,backPressuredTimeMsPerSecond,numRecordsInPerSecond,numRecordsOutPerSecond&agg=max")) { $m[$x.id] = [double]$x.max }; [pscustomobject]@{ Task = $v.name.Substring(0, 25); 'Busy %' = [math]::Round($m.busyTimeMsPerSecond / 10); 'Backpressured %' = [math]::Round($m.backPressuredTimeMsPerSecond / 10); 'Records/s' = [math]::Round([math]::Max($m.numRecordsInPerSecond, $m.numRecordsOutPerSecond)) } }
```

```
Task                      Busy % Backpressured % Records/s
----                      ------ --------------- ---------
Source: txn[1] -> Calc[2]      1              99      1936
GroupAggregate[4] -> Cons    100               0      2139
```

每秒大约处理 2,000 条，而每秒进来 5,000 条。这些速率是最近一分钟的平均值，所以反应比较慢；具体数字取决于机器配置。（记录数只在 task **之间**统计：在 Metrics 标签页和作业图下面的表格里，source 的接收记录数和 sink 的发送记录数都是 0。）

**6. 看 checkpoint**：作业 → **Checkpoints** → **History**

每次 checkpoint 要 **3 到 7 秒**，而状态只有大约 70 KB。修好之后（第 8 步），同样的 checkpoint 只要几十毫秒。

checkpoint barrier 是**跟着数据一起**在作业里流动的。有反压时，task 之间的缓冲区是满的，barrier 要排在前面所有记录的后面。checkpoint 越来越慢甚至超时，常常是反压最早能看到的信号。

**7. 找原因**

忙的那个 task 里有聚合和 MongoDB writer。聚合只是简单的 `COUNT` / `SUM`，所以去看 [job.sql](job.sql) 里的 sink：

```sql
  'sink.buffer-flush.max-rows' = '1'
```

MongoDB sink 平时会把行攒起来批量写：最多 `1000` 行（`sink.buffer-flush.max-rows`）或者每 `1s`（`sink.buffer-flush.interval`），先到哪个算哪个。设成 `1` 后，每一次更新都是一次单独的 MongoDB 请求，作业的时间都花在等 MongoDB 上了。

**8. 修复：带 savepoint 停止，用修好的作业恢复**

这个作业有状态（每个账户的笔数），所以不能直接取消再重新启动（见 [05-03](../03-savepoint-stop-resume/README_CN.md)）。先找到作业 ID：

```powershell
docker compose exec jobmanager ./bin/flink list -r
```

带 savepoint 停止 `ft05-monitoring`（换成实际的作业 ID；不是 `ft05-generator` 的 ID）：

```powershell
docker compose exec jobmanager ./bin/flink stop --savepointPath file:///tmp/flink-savepoints <作业 ID>
```

```
Savepoint completed. Path: file:/tmp/flink-savepoints/savepoint-feefe7-076aa3a841da
```

用 [job-fixed.sql](job-fixed.sql)（去掉了那个 sink 选项的同一个作业）从这个 savepoint 恢复（换成实际的 savepoint 路径）：

```powershell
docker compose run --rm sql-client bin/sql-client.sh -D "execution.savepoint.path=file:/tmp/flink-savepoints/savepoint-feefe7-076aa3a841da" -f "/examples/05. Fault Tolerance & Recovery/05-monitoring-troubleshooting/job-fixed.sql"
```

只改了 connector 选项，查询没变，所以 savepoint 里的状态还能用（实际测试过：作业恢复后所有计数都在）。

**9. 确认已经追上**，用第 3 到 6 步的命令

| | 修复前（job.sql） | 修复后（job-fixed.sql） |
|---|---|---|
| 每秒处理条数 | 约 2,000 | 追赶期间 8,000–13,000，之后 5,000（进来多少处理多少） |
| Consumer lag | 一直在涨 | 大约 2 分钟后回到 0 到 50,000 之间 |
| Source：Backpressured | 约 99% | 追上之后 0% |
| GroupAggregate：Busy | 100% | 追上之后约 30% |
| Checkpoint 耗时 | 3–7 秒 | 几十毫秒 |

这些是测试时的数字，当时作业在修复前已经落后了大约 4 分钟。

然后停掉两个作业：Flink UI → `ft05-generator` → Cancel Job，以及 `ft05-monitoring` → Cancel Job。**别忘了生成器**：它会一直每秒写 5,000 条消息。

测试中，停掉生成器、等作业处理完之后：topic 里一共 3,235,000 条消息，MongoDB 里 1,000 个账户的笔数加起来正好也是 3,235,000。经过 savepoint，没有丢，也没有重复计算。

## 反压的常见原因

| 原因 | 能看到什么 | 常见的解决办法 |
|---|---|---|
| sink 慢（逐行写、数据库慢或很远） | 包含 sink 的 task 很忙 | 批量写；提高 sink 并行度；换更快的目标 |
| 并行度不够 | 作业里每个 task 都很忙 | 提高并行度（source 最多到 Kafka 分区数），从 savepoint 恢复 |
| 数据倾斜：一个 key 占了大部分数据 | 一个并行实例很忙，其他的很闲：作业图里的 **Data Skew**，**BackPressure** 标签页里按 subtask 看 | 换一个 key，或者在热点 key 之前先做预聚合 |
| 磁盘上的大状态（RocksDB） | 很忙、checkpoint 慢、磁盘使用高 | 给 state backend 更多内存；状态 TTL（[04-09](../../04.%20Aggregations/09-state-ttl/README_CN.md)） |

## 要点总结

- 作业可以是 `RUNNING`、没有任何报错，但其实**已经没用了**：要盯住 **consumer lag**，它持续上涨时就告警。
- 从 source 往后看，第一个 **busy、但没有被反压**的 task 就是瓶颈。
- checkpoint 越来越慢，是反压的早期信号。
- 要修改有状态的作业，先带 savepoint 停止，再从 savepoint 恢复。
