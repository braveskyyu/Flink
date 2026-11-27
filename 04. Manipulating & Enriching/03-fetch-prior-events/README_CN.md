<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 04-03 Fetch prior events by key：取同一个 key 的上一条事件

[⬆ 返回首页](../../README_CN.md) | [04. Manipulating & Enriching](../README_CN.md)

**场景**：每次余额变化，都显示**同一个账户**的上一次余额、变化金额，并标记跌幅超过 50% 的情况。

```
me03.balance ─► 按账户取 LAG(balance) ─► me.me03_balance_change（MongoDB，主键 update_id）
```

参考教程：[Fetch prior events by key](https://developer.confluent.io/confluent-tutorials/lagging-events/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/balance.txt](data/balance.txt) | 测试消息，发送到 Kafka topic `me03.balance` |

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
SELECT
  update_id, acct_no, event_time, balance, prev_balance,
  balance - prev_balance                         AS change,
  COALESCE(balance < prev_balance * 0.5, FALSE)  AS big_drop
FROM (
  SELECT update_id, acct_no, CAST(event_time AS TIMESTAMP(3)) AS event_time, balance,
         LAG(balance) OVER w AS prev_balance
  FROM balance
  WINDOW w AS (PARTITION BY acct_no ORDER BY event_time)
);
```

- **`LAG(balance) OVER w`**：窗口 `w` 里上一行的 `balance`。
- **`WINDOW w AS (PARTITION BY acct_no ORDER BY event_time)`**：`w` 是同一个账户的所有行，按事件时间排序。`ORDER BY` 必须是时间属性，所以 `event_time` 定义了 watermark，每一行要等 watermark 超过它才会被处理。
- 账户的第一次更新**没有上一行**，所以 `prev_balance` 是 NULL，`change` 也是 NULL。`COALESCE(..., FALSE)` 把 NULL 比较的结果变成 `false`。
- LAG 的结果不能在**同一个** SELECT 的 `WHERE` 或计算里使用，所以标记放在外层查询里算。
- `LAG(balance, 2)` 取的是往前数第二行。

## 运行（PowerShell，在 examples 目录执行）

**1. 先建 1 个分区的输入 topic**

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic me03.balance --partitions 1
```

**2. 发测试数据**

```powershell
docker exec kcat kcat -b broker:9092 -t me03.balance -P -l "/examples/04. Manipulating & Enriching/03-fetch-prior-events/data/balance.txt"
```

最后一条消息（U6，账户 A9999，11:00）只用来推进 watermark，让前面的更新被处理。

**3. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Manipulating & Enriching/03-fetch-prior-events/job.sql"
```

**4. 看结果**

```powershell
'db.getSiblingDB("me").me03_balance_change.find().sort({event_time:1}).forEach(x => print(x._id+"  "+x.acct_no+"  "+x.event_time.toISOString().substr(11,5)+"  balance="+x.balance+"  prev="+x.prev_balance+"  change="+x.change+"  big_drop="+x.big_drop))' | docker exec -i mongo mongosh --quiet
```

**5. 停止作业**：Flink UI → `me03-fetch-prior-events` → Cancel Job

## 运行结果

```
U1  A1001  10:00  balance=5000.00  prev=null  change=null  big_drop=false
U2  A1002  10:05  balance=800.00  prev=null  change=null  big_drop=false
U3  A1001  10:10  balance=4200.00  prev=5000.00  change=-800.00  big_drop=false
U4  A1001  10:20  balance=300.00  prev=4200.00  change=-3900.00  big_drop=true
U5  A1002  10:30  balance=900.00  prev=800.00  change=100.00  big_drop=false
```

- 每个账户各自成链：U3 的上一行是 U1（A1001），不是 U2。
- U4 从 4,200 跌到 300（超过 50%），被标记出来。
- U6（A9999，11:00）还没有输出：watermark（10:59:55）还没超过它。

## 自己试试

- 在内层查询和 sink 表里加上 `LAG(balance, 2) OVER w AS prev2_balance`。
- 试试 `LEAD(balance) OVER w`。它在流上能用吗？（提示：它需要一行“未来”的数据。）
