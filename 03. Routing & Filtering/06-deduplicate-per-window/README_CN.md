<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 03-06 Deduplicate per time window：每个时间窗口内去重

[⬆ 返回首页](../../README_CN.md) | [03. Routing & Filtering](../README_CN.md)

**场景**：账户余额低于下限时，系统每次检查都会产生一条“低余额提醒”。为了不打扰客户，**同一账户每 1 小时最多通知 1 次**。

```
rf06.low-balance (Kafka) ─► 按 1 小时窗口 + 账户去重 ─► rf.rf06_low_balance_notify (MongoDB，主键 acct_no + window_start)
```

参考教程：[Deduplicate events per-time window](https://developer.confluent.io/confluent-tutorials/deduplication-windowed/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/low-balance.txt](data/low-balance.txt) | 测试消息，发送到 Kafka topic `rf06.low-balance` |

## 新概念：滚动窗口（TUMBLE）

把时间切成**固定长度、互不重叠**的一段一段，每条数据按它的事件时间落进其中一段：

```
|---- 10:00 ~ 11:00 ----|---- 11:00 ~ 12:00 ----|---- 12:00 ~ 13:00 ----|
   10:05  10:20  10:50     11:10  11:15  11:40     12:30
```

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
SELECT acct_no, balance, event_time, window_start, window_end
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY window_start, window_end, acct_no ORDER BY event_time ASC) AS rn
  FROM TABLE(TUMBLE(TABLE low_balance, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
)
WHERE rn = 1;
```

分两层看：

1. **最里层 `TABLE(TUMBLE(...))`**：窗口函数。它把 `low_balance` 表里的每条数据按 `event_time` 分到 1 小时的窗口里，并**多加两列** `window_start`、`window_end`。
2. **外面套上去重**（和 case 5 同样的写法）：只是 `PARTITION BY` 多了 `window_start, window_end`，意思是“同一个窗口里的同一个账户”算一组，组内取第一条。

## 和 case 5 普通去重的区别

| | case 5 普通去重 | 本 case 窗口去重 |
|---|---|---|
| 去重范围 | 永远（所有时间） | 每个窗口内单独去重 |
| 什么时候输出 | 第一条到达时**马上**输出 | **窗口结束后**才输出（watermark 超过 window_end） |
| 状态 | 一直保存（需要 TTL） | 窗口结束后**自动清理** |

## 运行（PowerShell）

**1. 先建 1 个分区的输入 topic**（窗口依赖 watermark，原因见[顶层 README](../README_CN.md)）

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic rf06.low-balance --partitions 1
```

**2. 发测试数据**

```powershell
docker exec kcat kcat -b broker:9092 -t rf06.low-balance -P -l "/examples/03. Routing & Filtering/06-deduplicate-per-window/data/low-balance.txt"
```

测试数据设计：

| 窗口 | A1001 | A1002 | A1003 |
|---|---|---|---|
| 10:00–11:00 | 10:05、10:20、10:50（3 条） | 10:30 | — |
| 11:00–12:00 | 11:10、11:40（2 条） | 11:15 | — |
| 12:00–13:00 | — | — | 12:30 |

**3. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Routing & Filtering/06-deduplicate-per-window/job.sql"
```

**4. 看结果**

```powershell
'db.getSiblingDB("rf").rf06_low_balance_notify.find().sort({_id:1}).forEach(x => print(x.acct_no+"  window="+x.window_start.toISOString()+"  first_alert="+x.event_time.toISOString()+"  balance="+x.balance))' | docker exec -i mongo mongosh --quiet
```

**5. 停止作业**：Flink UI → `rf06-deduplicate-per-window` → Cancel Job

## 运行结果

```
A1001  window=2026-11-26T10:00:00.000Z  first_alert=2026-11-26T10:05:00.000Z  balance=80.00
A1001  window=2026-11-26T11:00:00.000Z  first_alert=2026-11-26T11:10:00.000Z  balance=30.00
A1002  window=2026-11-26T10:00:00.000Z  first_alert=2026-11-26T10:30:00.000Z  balance=10.00
A1002  window=2026-11-26T11:00:00.000Z  first_alert=2026-11-26T11:15:00.000Z  balance=5.00
```

每条文档的 `_id` 是 `{ acct_no: 'A1001', window_start: ISODate('2026-11-26T10:00:00.000Z') }`，也就是“账户 + 窗口”。

- 10 点窗口：A1001 的 3 条只保留了第一条（10:05）；A1002 一条。
- 11 点窗口：A1001 的 2 条只保留了第一条（11:10）；A1002 一条。
- **A1003（12:30）没有输出！** 它属于 12:00–13:00 这个窗口，这个窗口要等 watermark 到 13:00 才关闭。现在 watermark 只到 12:29:55（最后一条数据的 12:30 减去 5 秒）。在那之前，还可能来更多时间在 12:00 到 13:00 之间的 A1003 提醒，其中有的可能比 12:30 还早，所以 Flink 还不能确定这个小时里哪一条才是第一条。

## 自己试试

- 让 12 点窗口输出：在 Kafka UI 里往 `rf06.low-balance` 发一条时间在 13:00:05 之后的消息，例如：
  `{"acct_no":"A9999","balance":1.00,"event_time":"2026-11-26 13:10:00"}`
  这条消息让 watermark 超过 13:00，A1003 那条就会输出。这就是“数据推动时间前进”。
- 把 `INTERVAL '1' HOUR` 改成 `INTERVAL '30' MINUTE`，预测一下会输出几条，再实际跑一次验证。
