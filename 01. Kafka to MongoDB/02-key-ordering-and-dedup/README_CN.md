<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 01-02 Key ordering and deduplication：消息 key 保证顺序 + 按版本号去重

[⬆ 返回首页](../../README_CN.md) | [01. Kafka to MongoDB](../README_CN.md)

[01-01](../01-basic-pipeline/README_CN.md) 的问题：没有任何“谁新谁旧”的判断，**Flink 最后处理到的消息直接覆盖 MongoDB**。消息又没有 key，同一账号的消息会散落在不同分区，顺序没有保证。重复或迟到的旧消息会把新数据覆盖掉。

这个 case 演示两层保护：

1. **Kafka 消息 key = 账号**：同一账号的消息总进同一个分区，分区内严格有序。
2. **Flink SQL 按 `version` 去重**：每个账号只保留 version 最大的一条，旧的、重复的消息不会再覆盖新数据。

```
                                                     ┌─► 不去重 ──────────► bank.loan_account_naive（对照组）
Kafka: loan-account-v2（key = 账号）─► Flink SQL 作业 ─┤
                                                     └─► 按 version 去重 ─► bank.loan_account_v2
```

同一个作业同时写两个集合做对比：`loan_account_naive` 不去重（对照组），`loan_account_v2` 去重。数据文件每行格式是 `key|value`，`|` 前面是消息 key（账号），后面是 JSON。

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | 带消息 key 和去重的 Flink SQL 作业，**重点看 (1) 和 (4)** |
| [data/01-in-order.txt](data/01-in-order.txt) | 第一批：按正常顺序发生的变化。LN0001 有 version 1→2→3 |
| [data/02-late-and-duplicate.txt](data/02-late-and-duplicate.txt) | 第二批：重复的 LN0001 v2、迟到的 LN0001 v1、迟到的 LN0003 v1 |
| [data/03-no-order.txt](data/03-no-order.txt) | 自己测试用的额外一批：LN0002 的 version 3、1、2，按这个（错误的）顺序发送 |

环境需要已经启动，见[安装](../../README_CN.md#安装)。

## 和 01-01 相比，SQL 多了什么

**(1) 读消息 key**

```sql
'key.format'           = 'raw',
'key.fields'           = 'msg_key',
'value.format'         = 'json',
'value.fields-include' = 'EXCEPT_KEY',
```

还用 `METADATA FROM 'partition'` / `'offset'` 把消息所在的分区和 offset 读出来，方便观察。

**(4) 去重：ROW_NUMBER + rn = 1**

```sql
SELECT ... FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY acct_no ORDER BY version DESC) AS rn
  FROM loan_account_kafka_v2
)
WHERE rn = 1;
```

- `PARTITION BY acct_no`：按账号分组
- `ORDER BY version DESC`：组内按版本号从大到小排
- `rn = 1`：每个账号只要版本最大的那条

Flink 会在**状态（state）**里记住每个账号当前最大的 version：
- 来了更大的 version → 排名第一变了 → 输出新结果 → MongoDB 更新
- 来了更小或相同的 version → 排名第一没变 → **什么都不输出** → MongoDB 不动

这个状态会随 checkpoint 一起保存，作业重启后还在。

**`EXECUTE STATEMENT SET BEGIN ... END;`**：把两条 INSERT 合成一个作业，共用同一个 Kafka source。

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

**1. 发第一批消息（带 key）**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account-v2 -P -K '|' -l "/examples/01. Kafka to MongoDB/02-key-ordering-and-dedup/data/01-in-order.txt"
```

`-K '|'` 的意思是每行 `|` 前面是 key，后面是 value。

**2. 看看每条消息进了哪个分区**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account-v2 -C -e -f 'key=%k partition=%p offset=%o\n'
```

结果：

```
key=LN0002 partition=0 offset=0
key=LN0003 partition=1 offset=0
key=LN0003 partition=1 offset=1
key=LN0001 partition=2 offset=0
key=LN0001 partition=2 offset=1
key=LN0001 partition=2 offset=2
```

**同一个 key 一定在同一个分区**，offset 就是先后顺序。也可以在 Kafka UI（<http://localhost:8080>）的 Messages 页里看 Key 和 Partition 两列。

**3. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/01. Kafka to MongoDB/02-key-ordering-and-dedup/job.sql"
```

**4. 对比两个集合**

```powershell
'const d=db.getSiblingDB("bank"); ["loan_account_naive","loan_account_v2"].forEach(n=>{print("--- "+n+" ---"); d[n].find().sort({_id:1}).forEach(x=>print(x._id+"  balance="+x.outstanding_bal+"  version="+x.version))})' | docker exec -i mongo mongosh --quiet
```

结果：第一批消息顺序正常，两个集合**一样**，都是最新版本。

```
--- loan_account_naive ---
LN0001  balance=410000.00  version=3
LN0002  balance=30000.00  version=1
LN0003  balance=0.00  version=2
--- loan_account_v2 ---
LN0001  balance=410000.00  version=3
LN0002  balance=30000.00  version=1
LN0003  balance=0.00  version=2
```

**5. 发第二批：重复 + 迟到的旧消息**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account-v2 -P -K '|' -l "/examples/01. Kafka to MongoDB/02-key-ordering-and-dedup/data/02-late-and-duplicate.txt"
```

再执行第 4 步的查询：

```
--- loan_account_naive ---
LN0001  balance=420000.00  version=1     ← 被迟到的 v1 覆盖，数据倒退了 ❌
LN0002  balance=30000.00  version=1
LN0003  balance=5000.00  version=1       ← 已结清的贷款又“复活”了 ❌
--- loan_account_v2 ---
LN0001  balance=410000.00  version=3     ← 保持最新 ✅
LN0002  balance=30000.00  version=1
LN0003  balance=0.00  version=2          ← 保持最新 ✅
```

**6. 停止作业**：Flink UI（<http://localhost:8081>）→ `example-01-key-ordering-and-dedup` → Cancel Job。

## 要点总结

| | 解决什么 | 解决不了什么 |
|---|---|---|
| 消息 key = 账号 | 同一账号**在 Kafka 里**有序 | 上游本身重发、重放了旧消息（第二批就是这种情况，key 再对也没用） |
| Flink 按 version 去重 | 重复、迟到的旧消息不会覆盖新数据 | 前提是消息里**有可靠的版本号** |
