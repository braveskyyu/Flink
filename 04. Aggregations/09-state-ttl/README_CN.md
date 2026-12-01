<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 04-09 State TTL：状态过期

[⬆ 返回首页](../../README_CN.md) | [04. Aggregations](../README_CN.md)

**场景**：和 [04-01](../01-count-by-key/README_CN.md) 一样按账户持续统计交易笔数，但算两遍：一遍不设状态 TTL，一遍设 30 秒的 TTL。可以看到 TTL 省下了什么，又有什么代价。

```
                 ┌─► GROUP BY acct_no（不设 TTL） ─► agg.ag09_txn_count
ag09.txn ─► Flink┤
                 └─► GROUP BY acct_no（TTL 30 秒）─► agg.ag09_txn_count_ttl
```

## 为什么需要状态 TTL？

流上的 `GROUP BY`、普通 join、去重、Top-N，会为**见过的每一个 key 永久保存状态**。如果 key 是账号，这没问题；但如果 key 不断出现新的、而且不会再回来（交易 ID、会话 ID、一次性的参考号），状态就会无限增长，直到作业内存不够，或者 checkpoint 变得非常慢。

**状态 TTL**（time to live）就是告诉 Flink：一个 key 超过这么长时间没有更新，就把它的状态删掉。

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业：两条 `INSERT`，其中一条带 `STATE_TTL` hint |
| [data/txn-1.txt](data/txn-1.txt) | 第一批：A1001 两笔，A1002 一笔 |
| [data/txn-2.txt](data/txn-2.txt) | 第二批，**等 30 秒以上**再发：A1001 又一笔，A1003 第一笔 |
| [data/txn-3.txt](data/txn-3.txt) | 第三批，第二批之后**马上**发：A1003 又一笔 |

## 关键 SQL（完整版见 [job.sql](job.sql)）

```sql
-- 不设 TTL
INSERT INTO txn_count
SELECT acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;

-- TTL 30 秒，只对这条查询生效
INSERT INTO txn_count_ttl
SELECT /*+ STATE_TTL('txn' = '30s') */ acct_no, COUNT(*) AS txn_count, SUM(amount) AS total_amount
FROM txn
GROUP BY acct_no;
```

设置 TTL 有两种方式：

| | 写法 | 作用范围 |
|---|---|---|
| 作业参数 | `SET 'table.exec.state.ttl' = '1 d';` | 作业里所有有状态的算子（默认 `0`，即不过期） |
| `STATE_TTL` hint | `SELECT /*+ STATE_TTL('<表名或别名>' = '<时长>') */ ...` | 单个聚合或 join；会覆盖作业参数 |

这个作业用 hint，是为了在一个作业里对比两种结果。实际项目里一般用作业参数。

TTL 是怎么算的：

- 从一个 key **最后一次更新**开始计时：账户每来一笔新交易，30 秒就重新开始算。
- 用的是**处理时间**（Flink 集群的时钟），不是数据里的事件时间。
- 过期时，Flink 只是**忘掉**这个状态，不会往 sink 发任何东西，所以 MongoDB 里的文档保持原样。

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

**1. 发第一批**

```powershell
docker exec kcat kcat -b broker:9092 -t ag09.txn -P -l "/examples/04. Aggregations/09-state-ttl/data/txn-1.txt"
```

**2. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Aggregations/09-state-ttl/job.sql"
```

**3. 查看结果**

```powershell
'const d=db.getSiblingDB("agg"); ["ag09_txn_count","ag09_txn_count_ttl"].forEach(n=>{print("--- "+n+" ---"); d[n].find().sort({_id:1}).forEach(x=>print(x._id+"  count="+x.txn_count+"  total="+x.total_amount))})' | docker exec -i mongo mongosh --quiet
```

两个集合一样：

```
--- ag09_txn_count ---
A1001  count=2  total=140.00
A1002  count=1  total=250.00
--- ag09_txn_count_ttl ---
A1001  count=2  total=140.00
A1002  count=1  total=250.00
```

**4. 至少等 30 秒**，再发第二批

```powershell
docker exec kcat kcat -b broker:9092 -t ag09.txn -P -l "/examples/04. Aggregations/09-state-ttl/data/txn-2.txt"
```

再执行第 3 步的查询：

```
--- ag09_txn_count ---
A1001  count=3  total=200.00
A1002  count=1  total=250.00
A1003  count=1  total=75.00
--- ag09_txn_count_ttl ---
A1001  count=1  total=60.00      ← A1001 的状态已经过期：从 0 重新开始计数
A1002  count=1  total=250.00     ← 状态也过期了，但文档没有变
A1003  count=1  total=75.00
```

**5. 马上发第三批**（距离第二批不到 30 秒）

```powershell
docker exec kcat kcat -b broker:9092 -t ag09.txn -P -l "/examples/04. Aggregations/09-state-ttl/data/txn-3.txt"
```

再执行第 3 步的查询：

```
--- ag09_txn_count ---
A1001  count=3  total=200.00
A1002  count=1  total=250.00
A1003  count=2  total=100.00
--- ag09_txn_count_ttl ---
A1001  count=1  total=60.00
A1002  count=1  total=250.00
A1003  count=2  total=100.00     ← 30 秒内有更新：状态还在，结果和不设 TTL 一样
```

**6. 停止作业**：Flink UI → `ag09-state-ttl` → Cancel Job

## 要点总结

- 状态 TTL 能防止状态无限增长，但**过期的 key 会从 0 重新开始**，而且不会有任何提示。TTL 要设得**比同一个 key 两次更新之间的最长间隔还长**。
- 适合的场景：按交易 ID 去重（重复消息几分钟内就会到，不会隔几个月）；对不再使用的 key 做 join 和聚合。
- 窗口聚合（[04-03](../03-tumbling-windows/README_CN.md) 到 [04-05](../05-cumulating-windows/README_CN.md)、[04-08](../08-top-n-per-window/README_CN.md)）不需要 TTL：窗口关闭时状态就会被删掉。
