<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 04-10 Watermark 和迟到数据

[⬆ 返回首页](../../README_CN.md) | [04. Aggregations](../README_CN.md)

**场景**：和 [04-03](../03-tumbling-windows/README_CN.md) 一样，按渠道统计每小时的交易笔数和金额，但事件**不是按顺序到达的**。可以看到 Flink 什么时候输出窗口结果、来得太晚的事件会怎样，以及怎样把这些事件留下来，而不是悄悄丢掉。

```
                 ┌─► 按渠道、1 小时 TUMBLE 窗口 ─► agg.ag10_hourly_volume
ag10.txn ─► Flink┤
                 └─► 赶不上窗口的迟到事件     ─► agg.ag10_late_txn
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业：watermark、窗口，以及另一条捕获迟到事件的 `INSERT` |
| [data/txn-1.txt](data/txn-1.txt) | 第一批：10:05 到 11:02 之间的 5 笔交易，其中一笔（10:58）是乱序到达的 |
| [data/txn-2.txt](data/txn-2.txt) | 第二批：11:20 的一笔交易 |
| [data/txn-3.txt](data/txn-3.txt) | 第三批：一笔 10:45 的交易，来得太晚；然后是 11:30 和 12:10 |

## 什么是 watermark

10:00–11:00 的窗口，不能在第一条 11:00 之后的事件到达时就输出：10:59 的事件可能还在路上（网络延迟、上游系统慢、某个分区读得晚一点）。Flink 需要知道**要等多久**。

**watermark** 就是 Flink 的判断：“这个时间之前的事件都已经到齐了”。它定义在 source 表上：

```sql
event_time  TIMESTAMP(3),
WATERMARK FOR event_time AS event_time - INTERVAL '5' MINUTE
```

- watermark = **目前见过的最大 `event_time` 减 5 分钟**，而且只会往前走。
- 所以一个事件**乱序不超过 5 分钟**，仍然会被算进去。
- watermark **超过窗口的结束时间**时，窗口才输出：10:00–11:00 的窗口要等见到 11:05 或更晚的事件。
- 如果一个事件所属的窗口**已经输出过了**，它就是**迟到数据**：窗口直接丢掉它，不报错，也没有日志。

watermark 是由**数据**推动的，不是由时钟推动的。没有新事件到达，watermark 就不动，还没结束的窗口就一直不输出。

## 关键 SQL（完整版见 [job.sql](job.sql)）

**(1) 空闲分区**

```sql
SET 'table.exec.source.idle-timeout' = '10 s';
```

**(2) 每小时窗口**

```sql
INSERT INTO hourly_volume
SELECT channel, window_start, window_end, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM TABLE(TUMBLE(TABLE txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
GROUP BY channel, window_start, window_end;
```

**(3) 捕获迟到事件**

```sql
INSERT INTO late_txn
SELECT txn_id, channel, amount, event_time, CURRENT_WATERMARK(event_time) AS watermark_at_arrival
FROM txn
WHERE CURRENT_WATERMARK(event_time) >= FLOOR(event_time TO HOUR) + INTERVAL '1' HOUR;
```

- `CURRENT_WATERMARK(event_time)` 是处理这个事件时的 watermark。
- `FLOOR(event_time TO HOUR) + INTERVAL '1' HOUR` 是这个事件所属的小时窗口的结束时间。
- 如果 watermark 已经到了这个时间，说明这个窗口在事件到达之前就输出了，查询 (2) 会丢掉它。查询 (3) 把它写到 `ag10_late_txn`，这样它就不会悄悄消失。

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

**1. 创建 2 个分区的输入 topic**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ag10.txn --partitions 2
```

所有数据都发到分区 0（下面的 `-p 0`），所以分区 1 一直是空的。这是故意的：用来说明为什么需要 `table.exec.source.idle-timeout`。

**2. 发第一批**

```powershell
docker exec kcat kcat -b broker:9092 -t ag10.txn -p 0 -P -l "/examples/04. Aggregations/10-watermark-late-data/data/txn-1.txt"
```

| txn_id | channel | amount | event_time | |
|---|---|---|---|---|
| W01 | ATM | 100.00 | 10:05 | |
| W02 | ONLINE | 200.00 | 10:20 | |
| W03 | ATM | 300.00 | 10:50 | |
| W04 | ATM | 50.00 | 11:02 | watermark → 10:57 |
| W05 | ONLINE | 150.00 | 10:58 | 比 W04 晚到（乱序），但它所属的 10:00–11:00 窗口还没关闭：会被算进去 |

**3. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Aggregations/10-watermark-late-data/job.sql"
```

**4. 查看结果**

```powershell
'const d=db.getSiblingDB("agg"); print("--- ag10_hourly_volume ---"); d.ag10_hourly_volume.find().sort({window_start:1, channel:1}).forEach(x => print(x.window_start.toISOString().substr(11,5)+"-"+x.window_end.toISOString().substr(11,5)+"  "+x.channel+"  count="+x.txn_count+"  total="+x.total_amount)); print("--- ag10_late_txn ---"); d.ag10_late_txn.find().sort({_id:1}).forEach(x => print(x._id+"  "+x.channel+"  "+x.amount+"  event_time="+x.event_time.toISOString().substr(11,5)+"  watermark_at_arrival="+x.watermark_at_arrival.toISOString().substr(11,5)))' | docker exec -i mongo mongosh --quiet
```

```
--- ag10_hourly_volume ---
--- ag10_late_txn ---
```

还没有结果。最新的事件是 11:02，所以 watermark 是 10:57：10:00–11:00 的窗口还没结束。

查看 watermark：Flink UI（<http://localhost:8081>）→ `ag10-watermark-late-data` → 点包含 `GlobalWindowAggregate` 的方框 → **Watermarks** 标签页。

**5. 发第二批**，再执行第 4 步的查询

```powershell
docker exec kcat kcat -b broker:9092 -t ag10.txn -p 0 -P -l "/examples/04. Aggregations/10-watermark-late-data/data/txn-2.txt"
```

W06（ONLINE，80.00，11:20）把 watermark 推到 11:15，超过了 10:00–11:00 窗口的结束时间：

```
--- ag10_hourly_volume ---
10:00-11:00  ATM  count=2  total=400.00
10:00-11:00  ONLINE  count=2  total=350.00
--- ag10_late_txn ---
```

W05（10:58）比 W04（11:02）晚到，但还是被算进去了：它到达时 watermark 只有 10:57，10:00–11:00 窗口还没关闭（要等 watermark 到 11:00）。watermark 不筛选事件，只决定窗口什么时候关闭。

**6. 发第三批**，再执行第 4 步的查询

```powershell
docker exec kcat kcat -b broker:9092 -t ag10.txn -p 0 -P -l "/examples/04. Aggregations/10-watermark-late-data/data/txn-3.txt"
```

| txn_id | channel | amount | event_time | |
|---|---|---|---|---|
| W07 | ATM | 500.00 | 10:45 | watermark 已经是 11:15：**迟到** |
| W08 | ONLINE | 40.00 | 11:30 | |
| W09 | ATM | 70.00 | 12:10 | watermark → 12:05：11:00–12:00 的窗口输出 |

```
--- ag10_hourly_volume ---
10:00-11:00  ATM  count=2  total=400.00              ← 没有包含 W07（500.00）
10:00-11:00  ONLINE  count=2  total=350.00
11:00-12:00  ATM  count=1  total=50.00
11:00-12:00  ONLINE  count=2  total=120.00
--- ag10_late_txn ---
W07  ATM  500.00  event_time=10:45  watermark_at_arrival=11:15
```

10:00–11:00 的 ATM 结果还是 400.00：窗口结果输出后就不会再变。如果没有查询 (3)，W07 就无声无息地消失了。

**7. 停止作业**：Flink UI → `ag10-watermark-late-data` → Cancel Job

## 一个坑：没有消息的分区

Kafka 的每个分区有自己的 watermark，source 往下游传的是其中**最小**的那个。一个从来没收到过消息的分区根本没有 watermark，于是整个 source 都被它拖住。

这一点实际测试过：同一个作业**去掉** `SET 'table.exec.source.idle-timeout'` 那一行，发完第一批和第二批之后，**一个窗口都没有输出**，`GlobalWindowAggregate` 的 Watermarks 标签页显示 *No Watermark*。作业状态是 `RUNNING`，没有任何报错。

设置 `table.exec.source.idle-timeout = 10 s` 后，一个分区 10 秒没收到消息就被标记为**空闲（idle）**，不再参与计算。生产环境里这种情况比想象中常见：

- topic 的分区数比活跃的 key 多，或者某个分区本来就很少有消息（比如夜间）。
- 作业的并行度比分区数大，有的 source task 根本分不到分区。

也可以按表设置，用 Kafka 表选项 `'scan.watermark.idle-timeout'`，效果一样（也实际测试过）。

## watermark 的延迟设多少

| 延迟 | 效果 |
|---|---|
| 短（比如 5 秒） | 结果输出得早，但更多事件会被当作迟到数据丢掉 |
| 长（比如 1 小时） | 迟到的事件少，但每个窗口结果都要多等这么久，状态里同时保存的窗口也更多 |

先测量实际数据的乱序程度：比较每个事件的 `event_time` 和它到达 Kafka 的时间（`timestamp` 元数据列）。延迟要覆盖绝大部分事件，剩下的用查询 (3) 的办法捕获。

如果迟到的事件必须改变结果，就不应该用窗口：用普通的 `GROUP BY channel, FLOOR(event_time TO HOUR)`（[04-01](../01-count-by-key/README_CN.md) 的写法），不管事件来得多晚都会更新结果；但它会永久保存每个小时的状态，所以需要设置[状态 TTL](../09-state-ttl/README_CN.md)。

## 要点总结

- watermark 是 Flink 的判断：“这个时间之前的事件都到齐了”。它由数据推动，不由时钟推动。
- 窗口在 watermark 超过它的结束时间时输出一次。已经输出的窗口再收到事件，会**直接丢掉，不报错**：用 `CURRENT_WATERMARK` 把它们捕获下来。
- 空的或很安静的 Kafka 分区会让 watermark 停住。要设置 `table.exec.source.idle-timeout`。
- 作业是 `RUNNING`，但窗口一直没有结果：先看 **Watermarks** 标签页。
