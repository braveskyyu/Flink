<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 例子 01：Kafka → MongoDB

[⬆ 返回首页](../README_CN.md)

其他所有例子的起点，分两部分：

- **第 1 部分：最基本的链路**。Flink 从 Kafka topic 读 JSON 消息 → 过滤 / 转换 → upsert 写入 MongoDB。
- **第 2 部分：消息 key 保证顺序 + 按版本号去重**。消息迟到或重复时，第 1 部分会出什么问题，以及两层保护。

```
第 1 部分：kcat（模拟上游系统）──► Kafka: loan-account ──► Flink SQL 作业 ──► MongoDB: bank.loan_account

                                                              ┌─► 不去重 ──────────► bank.loan_account_naive（对照组）
第 2 部分：Kafka: loan-account-v2（key = 账号）─► Flink ──────┤
                                                              └─► 按 version 去重 ─► bank.loan_account_v2
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | 第 1 部分：Flink SQL 作业，**重点看这个**，每一步都有注释 |
| [data/loan-account.jsonl](data/loan-account.jsonl) | 第 1 部分：5 条测试消息：3 条正常、1 条 `TEST`（会被过滤）、1 条不是 JSON（会被跳过） |
| [data/loan-account-update.jsonl](data/loan-account-update.jsonl) | 第 1 部分：LN0001 的一条更新消息，用来演示 upsert |
| [job-dedup.sql](job-dedup.sql) | 第 2 部分：带消息 key 和去重的 Flink SQL 作业，**重点看 (1) 和 (4)** |
| [data/01-in-order.txt](data/01-in-order.txt) | 第 2 部分第一批：按正常顺序发生的变化。LN0001 有 version 1→2→3 |
| [data/02-late-and-duplicate.txt](data/02-late-and-duplicate.txt) | 第 2 部分第二批：重复的 LN0001 v2、迟到的 LN0001 v1、迟到的 LN0003 v1 |
| [data/03-no-order.txt](data/03-no-order.txt) | 第 2 部分，自己测试用的额外一批：LN0002 的 version 3、1、2，按这个（错误的）顺序发送 |

环境需要已经启动，见[安装](../README_CN.md#安装)。所有命令都是 PowerShell，在 examples 目录执行。

---

## 第 1 部分：最基本的链路

先不涉及 CDC，消息就是普通 JSON。

### job.sql 只做了 3 件事

1. **CREATE TABLE（Kafka source）**：告诉 Flink 去哪个 topic 读、消息是 JSON、有哪些字段。建表本身不读任何数据。
2. **CREATE TABLE（MongoDB sink）**：告诉 Flink 写到哪个库、哪个集合。
   定义了 `PRIMARY KEY (acct_no)` 后进入 **upsert 模式**：`acct_no` 的值成为 MongoDB 的 `_id`，同一个账号的新消息会**覆盖**旧文档，不会多出一条。
3. **INSERT INTO … SELECT …**：真正的作业。提交后在 Flink 集群上**一直运行**，Kafka 每来一条消息就处理一条。

Flink SQL 的核心思路：**把 Kafka topic 和 MongoDB 集合都当成“表”，作业就是一条 `INSERT INTO 目标表 SELECT … FROM 源表`。**

### 运行步骤

**1. 往 Kafka 发测试消息**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account -P -l "/examples/01-kafka-to-mongodb/data/loan-account.jsonl"
```

发完后可以在 **Kafka UI** 里看到这些消息：<http://localhost:8080> → Topics → `loan-account` → Messages。

**2. 提交 Flink SQL 作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f /examples/01-kafka-to-mongodb/job.sql
```

看到 `SQL update statement has been successfully submitted to the cluster` 和一个 Job ID 就成功了。
打开 Flink Web UI <http://localhost:8081>，可以看到名为 `example-01-kafka-to-mongodb` 的作业处于 RUNNING。

**3. 查看 MongoDB 里的结果**

```powershell
'db.getSiblingDB("bank").loan_account.find().forEach(d => printjson(d))' | docker exec -i mongo mongosh --quiet
```

预期：3 条文档（LN0001、LN0002、LN0003）。`loan_type` 已变成大写，多了计算字段 `repaid_amt`，金额是 `Decimal128`。
`TEST` 那条被 WHERE 过滤掉了；`this is not json` 那行被 `json.ignore-parse-errors` 跳过了。

**4. 演示 upsert：发一条 LN0001 的更新**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account -P -l "/examples/01-kafka-to-mongodb/data/loan-account-update.jsonl"
```

```powershell
'print("count=" + db.getSiblingDB("bank").loan_account.countDocuments()); printjson(db.getSiblingDB("bank").loan_account.findOne({_id:"LN0001"}))' | docker exec -i mongo mongosh --quiet
```

预期：文档数仍然是 **3**；LN0001 的 `outstanding_bal` 变成 415000.00，`repaid_amt` 变成 85000.00。

**5. 停止作业**

在 Flink Web UI 里点进作业 → 右上角 **Cancel Job**。
（作业不停的话会一直运行、一直等新消息，这是流处理的正常状态。）

---

## 第 2 部分：消息 key 保证顺序 + 按版本号去重

第 1 部分的问题：没有任何“谁新谁旧”的判断，**Flink 最后处理到的消息直接覆盖 MongoDB**。消息又没有 key，同一账号的消息会散落在不同分区，顺序没有保证。重复或迟到的旧消息会把新数据覆盖掉。

第 2 部分演示两层保护：

1. **Kafka 消息 key = 账号**：同一账号的消息总进同一个分区，分区内严格有序。
2. **Flink SQL 按 `version` 去重**：每个账号只保留 version 最大的一条，旧的、重复的消息不会再覆盖新数据。

同一个作业同时写两个集合做对比：`loan_account_naive` 不去重（对照组），`loan_account_v2` 去重。数据文件每行格式是 `key|value`，`|` 前面是消息 key（账号），后面是 JSON。

### 和第 1 部分相比，SQL 多了什么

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

### 运行步骤

**1. 发第一批消息（带 key）**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account-v2 -P -K '|' -l "/examples/01-kafka-to-mongodb/data/01-in-order.txt"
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
docker compose run --rm sql-client bin/sql-client.sh -f /examples/01-kafka-to-mongodb/job-dedup.sql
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
docker exec kcat kcat -b broker:9092 -t loan-account-v2 -P -K '|' -l "/examples/01-kafka-to-mongodb/data/02-late-and-duplicate.txt"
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

### 要点总结

| | 解决什么 | 解决不了什么 |
|---|---|---|
| 消息 key = 账号 | 同一账号**在 Kafka 里**有序 | 上游本身重发、重放了旧消息（第二批就是这种情况，key 再对也没用） |
| Flink 按 version 去重 | 重复、迟到的旧消息不会覆盖新数据 | 前提是消息里**有可靠的版本号** |
