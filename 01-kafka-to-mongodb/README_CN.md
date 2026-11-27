<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 例子 01：Flink SQL —— Kafka → MongoDB

[⬆ 返回首页](../README_CN.md)

最简单的一条链路：**Flink 从 Kafka topic 读 JSON 消息 → 过滤 / 转换 → upsert 写入 MongoDB**。
先不涉及 CDC，消息就是普通 JSON。

```
kcat（模拟上游系统）──► Kafka topic: loan-account ──► Flink SQL 作业 ──► MongoDB: bank.loan_account
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业，**重点看这个**，每一步都有注释 |
| [data/loan-account.jsonl](data/loan-account.jsonl) | 5 条测试消息：3 条正常、1 条 `TEST`（会被过滤）、1 条不是 JSON（会被跳过） |
| [data/loan-account-update.jsonl](data/loan-account-update.jsonl) | LN0001 的一条更新消息，用来演示 upsert |

## job.sql 只做了 3 件事

1. **CREATE TABLE（Kafka source）**：告诉 Flink 去哪个 topic 读、消息是 JSON、有哪些字段。建表本身不读任何数据。
2. **CREATE TABLE（MongoDB sink）**：告诉 Flink 写到哪个库、哪个集合。
   定义了 `PRIMARY KEY (acct_no)` 后进入 **upsert 模式**：`acct_no` 的值成为 MongoDB 的 `_id`，同一个账号的新消息会**覆盖**旧文档，不会多出一条。
3. **INSERT INTO … SELECT …**：真正的作业。提交后在 Flink 集群上**一直运行**，Kafka 每来一条消息就处理一条。

Flink SQL 的核心思路：**把 Kafka topic 和 MongoDB 集合都当成“表”，作业就是一条 `INSERT INTO 目标表 SELECT … FROM 源表`。**

## 运行步骤（PowerShell，在 examples 目录执行）

环境需要已经启动，见[安装](../README_CN.md#安装)。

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

## 自己动手改一改

- 在 `WHERE` 里加一个条件，比如只要 `ccy = 'SGD'`，重新提交，看结果变化。
- 在 sink 表里加一个字段，比如 `is_closed BOOLEAN`，在 SELECT 里写 `status = 'CLOSED' AS is_closed`。
- 用交互模式玩：去掉提交命令最后的 `-f /examples/01-kafka-to-mongodb/job.sql`，进入 `Flink SQL>` 提示符后，逐条粘贴语句，再试试 `SELECT * FROM loan_account_kafka;`，直接在终端里看 Kafka 的数据。
- 重新提交前，记得先在 Web UI 里 Cancel 旧作业，否则会有两个作业同时写同一个集合。
