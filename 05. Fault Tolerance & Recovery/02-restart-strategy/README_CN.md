<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 05-02 重启策略与“毒消息”

[⬆ 返回首页](../../README_CN.md) | [05. Fault Tolerance & Recovery](../README_CN.md)

**场景**：上游系统把金额以文本形式发过来。其中一条消息是 `"12x.50"`，不是数字。作业在这条消息上失败、重启、再次读到同一条消息、再次失败，重启 3 次后放弃。然后用修正版：把坏消息放进“死信”集合，作业继续运行。

```
ft02.txn ─► CAST(amount AS DECIMAL) ─► ✗ 遇到 "12x.50" 失败 ─► 重启 ×3 ─► FAILED          (job.sql)

ft02.txn ─► TRY_CAST(amount AS DECIMAL) ─┬─ 有效 ─► ft.ft02_account_totals_fixed        (job-fixed.sql)
                                         └─ 无效 ─► ft.ft02_bad_txn（死信）
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | 会失败的作业：`CAST`，重启策略最多 3 次 |
| [job-fixed.sql](job-fixed.sql) | 修正后的作业：`TRY_CAST`，有效数据做聚合，无效数据进死信集合 |
| [data/txn.txt](data/txn.txt) | 5 笔交易，发送到 Kafka topic `ft02.txn`；第 3 笔（`P03`）的金额是 `"12x.50"` |

## 关键 SQL

[job.sql](job.sql)：

```sql
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '3';
SET 'restart-strategy.fixed-delay.delay' = '5 s';

INSERT INTO account_totals
SELECT acct_no, COUNT(*) AS txn_count, SUM(CAST(amount AS DECIMAL(17, 2))) AS total_amount
FROM txn
GROUP BY acct_no;
```

[job-fixed.sql](job-fixed.sql)：

```sql
CREATE TEMPORARY VIEW txn_parsed AS
SELECT txn_id, acct_no, amount, TRY_CAST(amount AS DECIMAL(17, 2)) AS amount_num
FROM txn;

-- 放在 EXECUTE STATEMENT SET 里：
INSERT INTO account_totals SELECT ... FROM txn_parsed WHERE amount_num IS NOT NULL GROUP BY acct_no;
INSERT INTO bad_txn        SELECT ... FROM txn_parsed WHERE amount_num IS NULL;
```

- 文本不是数字时，`CAST` 会抛出错误；`TRY_CAST` 则返回 `NULL`。
- **死信**集合把坏消息连同原因保存下来，方便之后有人检查。作业本身继续运行。

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

**1. 创建只有 1 个分区的 topic**（这样消息按文件顺序读取，每次结果都一样）

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ft02.txn --partitions 1
```

**2. 发送数据并提交会失败的作业**

```powershell
docker exec kcat kcat -b broker:9092 -t ft02.txn -P -l "/examples/05. Fault Tolerance & Recovery/02-restart-strategy/data/txn.txt"
```

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/02-restart-strategy/job.sql"
```

**3. 在 Flink UI 里观察作业**（<http://localhost:8081>）→ `ft02-restart-strategy`

大约 20 秒内，状态依次是 `RUNNING` → `RESTARTING` → `RUNNING` → … → **`FAILED`**。**Exceptions** 标签页列出 **4** 次失败：第一次运行加上 3 次重启。每次的根本原因都一样：

```
java.lang.NumberFormatException: For input string: '12x.50'.
```

每次重启都退回到上一个 checkpoint，再次读到 `P03`，再次失败。重启能解决临时问题（机器丢失、网络抖动），解决不了坏数据。

**4. 查看失败前写入了什么**

```powershell
'db.getSiblingDB("ft").ft02_account_totals.find().sort({_id:1}).forEach(x => print(x._id+"  count="+x.txn_count+"  total="+x.total_amount))' | docker exec -i mongo mongosh --quiet
```

```
A1001  count=1  total=100.00
A1002  count=1  total=250.00
```

只有 `P01` 和 `P02` 写进去了。`P04` 和 `P05` 从来没有被处理，因为作业一直过不了 `P03`。

**5. 提交修正后的作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/02-restart-strategy/job-fixed.sql"
```

**6. 查看两个集合**

```powershell
'db.getSiblingDB("ft").ft02_account_totals_fixed.find().sort({_id:1}).forEach(x => print(x._id+"  count="+x.txn_count+"  total="+x.total_amount)); print("--- bad ---"); db.getSiblingDB("ft").ft02_bad_txn.find().forEach(x => print(x._id+"  "+x.acct_no+"  amount="+x.amount+"  reason="+x.reason))' | docker exec -i mongo mongosh --quiet
```

```
A1001  count=1  total=100.00
A1002  count=2  total=400.00
A1003  count=1  total=75.00
--- bad ---
P03  A1001  amount=12x.50  reason=amount is not a number
```

4 笔有效交易都统计进去了，`P03` 被单独放在 `ft02_bad_txn` 里。

**7. 停止作业**：Flink UI → `ft02-restart-strategy-fixed` → Cancel Job。（`ft02-restart-strategy` 已经是失败状态。）

## 要点总结

| | 临时故障（TaskManager 丢失、网络问题） | 坏数据（毒消息） |
|---|---|---|
| 重启有用吗？ | 有用，下一次通常就成功了（[case 1](../01-checkpoint-auto-restart/README_CN.md)） | 没用，同一条消息每次都失败 |
| 怎么办 | 选择重启次数和间隔都足够的重启策略 | 在 SQL 里处理坏数据：`TRY_CAST`、`COALESCE`、过滤条件、死信表 |

如果 JSON 根本无法解析，Kafka source 的选项 `'json.ignore-parse-errors' = 'true'` 会跳过这条消息（[01-01](../../01.%20Kafka%20to%20MongoDB/01-basic-pipeline/README_CN.md) 用了它）。但这条消息就被悄悄丢掉了；死信表则会把它保留下来。
