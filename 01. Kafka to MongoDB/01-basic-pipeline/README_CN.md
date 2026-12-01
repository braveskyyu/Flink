<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 01-01 Basic pipeline：Kafka → MongoDB 基本链路

[⬆ 返回首页](../../README_CN.md) | [01. Kafka to MongoDB](../README_CN.md)

其他所有例子的起点：Flink 从 Kafka topic 读 JSON 消息 → 过滤 / 转换 → upsert 写入 MongoDB。先不涉及 CDC，消息就是普通 JSON。

```
kcat（模拟上游系统）──► Kafka: loan-account ──► Flink SQL 作业 ──► MongoDB: bank.loan_account
```

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业，**重点看这个**，每一步都有注释 |
| [data/loan-account.txt](data/loan-account.txt) | 5 条测试消息：3 条正常、1 条 `TEST`（会被过滤）、1 条不是 JSON（会被跳过） |
| [data/loan-account-update.txt](data/loan-account-update.txt) | LN0001 的一条更新消息，用来演示 upsert |

环境需要已经启动，见[安装](../../README_CN.md#安装)。

## job.sql 只做了 3 件事

1. **CREATE TABLE（Kafka source）**：告诉 Flink 去哪个 topic 读、消息是 JSON、有哪些字段。建表本身不读任何数据。
2. **CREATE TABLE（MongoDB sink）**：告诉 Flink 写到哪个库、哪个集合。
   定义了 `PRIMARY KEY (acct_no)` 后进入 **upsert 模式**：`acct_no` 的值成为 MongoDB 的 `_id`，同一个账号的新消息会**覆盖**旧文档，不会多出一条。
3. **INSERT INTO … SELECT …**：真正的作业。提交后在 Flink 集群上**一直运行**，Kafka 每来一条消息就处理一条。

Flink SQL 的核心思路：**把 Kafka topic 和 MongoDB 集合都当成“表”，作业就是一条 `INSERT INTO 目标表 SELECT … FROM 源表`。**

## 运行步骤（PowerShell，在 examples 目录执行）

> 这些命令要在 **Windows PowerShell** 里执行，不要用 cmd（命令提示符）：其中有些用的是 PowerShell 的语法，在 cmd 里会出错。

**1. 往 Kafka 发测试消息**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account -P -l "/examples/01. Kafka to MongoDB/01-basic-pipeline/data/loan-account.txt"
```

发完后可以在 **Kafka UI** 里看到这些消息：<http://localhost:8080> → Topics → `loan-account` → Messages。

**2. 提交 Flink SQL 作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/01. Kafka to MongoDB/01-basic-pipeline/job.sql"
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
docker exec kcat kcat -b broker:9092 -t loan-account -P -l "/examples/01. Kafka to MongoDB/01-basic-pipeline/data/loan-account-update.txt"
```

```powershell
'print("count=" + db.getSiblingDB("bank").loan_account.countDocuments()); printjson(db.getSiblingDB("bank").loan_account.findOne({_id:"LN0001"}))' | docker exec -i mongo mongosh --quiet
```

预期：文档数仍然是 **3**；LN0001 的 `outstanding_bal` 变成 415000.00，`repaid_amt` 变成 85000.00。

**5. 停止作业**

在 Flink Web UI 里点进作业 → 右上角 **Cancel Job**。
（作业不停的话会一直运行、一直等新消息，这是流处理的正常状态。）

## 参考：Kafka 表的参数

[job.sql](job.sql) 里 Kafka source 表的 `WITH (...)` 部分：

```sql
WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'loan-account',
  'properties.bootstrap.servers' = 'broker:9092',
  'properties.group.id'          = 'example-01',
  'scan.startup.mode'            = 'earliest-offset',
  'format'                       = 'json',
  'json.ignore-parse-errors'     = 'true'
);
```

| 参数 | 这里的值 | 含义 |
|---|---|---|
| `connector` | `kafka` | 这张表用哪个连接器 |
| `topic` | `loan-account` | 读哪个 topic |
| `properties.bootstrap.servers` | `broker:9092` | 连接哪些 Kafka broker（逗号分隔） |
| `properties.group.id` | `example-01` | Kafka consumer group；Flink 把读到的 offset 提交到这个 group 下 |
| `scan.startup.mode` | `earliest-offset` | 从 topic 里最早的消息开始读 |
| `format` | `json` | 每条消息的 value 是 JSON |
| `json.ignore-parse-errors` | `true` | 遇到不是合法 JSON 的消息就跳过，而不是让作业失败 |

下面所有参数都来自 Flink 1.20 官方文档：[Kafka SQL 连接器](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/kafka/)和 [JSON 格式](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/json/)。

### Kafka 连接器的全部参数

**连接与 topic**

| 参数 | 必填 | 默认值 | 含义 |
|---|---|---|---|
| `connector` | 是 | | 固定写 `'kafka'` |
| `topic` | `topic` / `topic-pattern` 二选一 | | topic 名称；source 可以读多个，用 `;` 分隔（如 `'topic-1;topic-2'`） |
| `topic-pattern` | | | 正则表达式；source 读所有匹配的 topic |
| `properties.bootstrap.servers` | 是 | | Kafka broker 列表，逗号分隔 |
| `properties.group.id` | 否（只用于 source） | `KafkaSource-{表名}` | consumer group ID |
| `properties.*` | 否 | | 其他任何 Kafka 客户端参数，见[下文](#传递-kafka-客户端参数properties) |
| `scan.topic-partition-discovery.interval` | 否 | `5 minutes` | 多久检查一次有没有新分区（以及匹配 `topic-pattern` 的新 topic）；设为 `0` 关闭 |

**消息格式（key 和 value）**

| 参数 | 必填 | 默认值 | 含义 |
|---|---|---|---|
| `format` / `value.format` | 是（二选一） | | 消息 value 的格式：`json`、`csv`、`avro`、`raw` 等 |
| `key.format` | 否 | | 消息 key 的格式；设置了它就必须设置 `key.fields` |
| `key.fields` | 否 | `[]` | 组成 key 的表字段，用 `;` 分隔 |
| `key.fields-prefix` | 否 | | key 字段的前缀，避免和 value 字段重名；需要 `value.fields-include = 'EXCEPT_KEY'` |
| `value.fields-include` | 否 | `ALL` | `ALL`：key 字段也包含在 value 里；`EXCEPT_KEY`：不包含 |

[01-02](../02-key-ordering-and-dedup/README_CN.md) 就是用 `key.format`、`key.fields` 和 `value.fields-include` 读取消息 key 的。

**从哪里开始读**

| 参数 | 默认值 | 含义 |
|---|---|---|
| `scan.startup.mode` | `group-offsets` | `earliest-offset`：从第一条消息开始。`latest-offset`：只读新消息。`group-offsets`：从 consumer group 上次提交的 offset 开始。`timestamp`：从某个时间点开始。`specific-offsets`：每个分区从指定的 offset 开始。 |
| `scan.startup.timestamp-millis` | | `timestamp` 模式的开始时间（epoch 毫秒） |
| `scan.startup.specific-offsets` | | `specific-offsets` 模式的 offset，如 `'partition:0,offset:42;partition:1,offset:300'` |

`scan.startup.mode` 只在作业全新启动时生效。从 checkpoint 或 savepoint 恢复的作业，会从快照里保存的 offset 接着读，见 [05 – 参数说明](../../05.%20Fault%20Tolerance%20%26%20Recovery/README_CN.md#参数说明)。

**读到哪里停止（有界 source）**

Kafka source 默认永远不会结束。设置下面的参数后，它会在指定位置停止，像批处理作业一样：

| 参数 | 默认值 | 含义 |
|---|---|---|
| `scan.bounded.mode` | `unbounded` | `latest-offset`、`group-offsets`、`timestamp` 或 `specific-offsets` |
| `scan.bounded.timestamp-millis` | | `timestamp` 模式的结束时间（epoch 毫秒） |
| `scan.bounded.specific-offsets` | | 每个分区的结束 offset，格式同上 |

**写入 Kafka（只用于 sink）**

| 参数 | 默认值 | 含义 |
|---|---|---|
| `sink.partitioner` | `default` | 数据怎么分到各个分区：`default`（消息有 key 时按 key）、`fixed`（每个 Flink 任务只写一个分区）、`round-robin`，或者自定义类 |
| `sink.delivery-guarantee` | `at-least-once` | `at-least-once`、`exactly-once`（使用 Kafka 事务）或 `none` |
| `sink.transactional-id-prefix` | | `exactly-once` 时必填：Kafka 事务 ID 的前缀 |
| `sink.parallelism` | 和上游算子相同 | sink 的并行度 |
| `sink.semantic` | | 已弃用，改用 `sink.delivery-guarantee` |

### 传递 Kafka 客户端参数：`properties.*`

任何 Kafka consumer 或 producer 参数，加上 `properties.` 前缀就能传进去；Flink 会去掉前缀，交给 Kafka 客户端。例如：

```sql
'properties.allow.auto.create.topics' = 'false',
'properties.max.poll.records'         = '500',
```

连接有安全认证的 Kafka 集群也是同样的方式，用的就是普通的 Kafka 客户端参数：

```sql
'properties.security.protocol' = 'SASL_SSL',
'properties.sasl.mechanism'    = '...',
'properties.sasl.jaas.config'  = '...',
'properties.ssl.truststore.location' = '...',
```

文档里说明，有些客户端参数会被 Flink 自己覆盖（举的例子是 `auto.offset.reset`）：开始读取的位置由 `scan.startup.mode` 决定。有一种情况 `properties.auto.offset.reset` 仍然有用：`scan.startup.mode = 'group-offsets'` 时，如果这个 group 还没有提交过 offset，就由它决定从哪里开始。[05-03](../../05.%20Fault%20Tolerance%20%26%20Recovery/03-savepoint-stop-resume/README_CN.md) 就是这样用 `'properties.auto.offset.reset' = 'earliest'` 的。

### JSON 格式参数

| 参数 | 默认值 | 含义 |
|---|---|---|
| `json.ignore-parse-errors` | `false` | `true`：解析不了的行直接跳过，解析不了的字段设为 NULL，而不是让作业失败 |
| `json.fail-on-missing-field` | `false` | `true`：JSON 里缺少表的某个字段时报错。为 `false` 时该列是 NULL。 |
| `json.timestamp-format.standard` | `'SQL'` | JSON 里时间戳的格式（读和写都用）：`SQL`（`2026-11-25 09:00:00`）或 `ISO-8601`（`2026-11-25T09:00:00`） |
| `json.map-null-key.mode` | `'FAIL'` | `MAP` 列里 key 为 NULL 时怎么办：`FAIL` 报错、`DROP` 丢掉这一项，或 `LITERAL`（用 `json.map-null-key.literal` 替换） |
| `json.map-null-key.literal` | `'null'` | 模式为 `LITERAL` 时，用来替换 NULL key 的字符串 |
| `json.encode.decimal-as-plain-number` | `false` | `true`：小数按普通数字写（`0.000000027`），而不是科学计数法（`2.7E-8`） |
| `json.encode.ignore-null-fields` | `false` | `true`：写 JSON 时省略值为 NULL 的字段 |
| `decode.json-parser.enabled` | `true` | 使用更快的流式 JSON 解析器；遇到兼容问题时可以设为 `false`，退回旧的解析方式 |

`json.ignore-parse-errors` 会让坏消息悄悄消失。如果想把这些消息留下来检查，见 [05-02](../../05.%20Fault%20Tolerance%20%26%20Recovery/02-restart-strategy/README_CN.md) 里的死信集合。

### Kafka 元数据列

除了消息内容，source 表还可以用 `METADATA FROM '...'` 把 Kafka 的元数据读成列（01-02 读了 `partition` 和 `offset`）：

| Key | 类型 | 含义 | 读 / 写 |
|---|---|---|---|
| `topic` | `STRING NOT NULL` | 消息所在的 topic | R/W |
| `partition` | `INT NOT NULL` | 分区 | R |
| `offset` | `BIGINT NOT NULL` | 在分区里的 offset | R |
| `timestamp` | `TIMESTAMP_LTZ(3) NOT NULL` | 消息的时间戳 | R/W |
| `timestamp-type` | `STRING NOT NULL` | `NoTimestampType`、`CreateTime` 或 `LogAppendTime` | R |
| `headers` | `MAP NOT NULL` | 消息头（值是原始字节） | R/W |
| `leader-epoch` | `INT NULL` | leader epoch（如果有） | R |

```sql
kafka_partition INT    METADATA FROM 'partition' VIRTUAL,
kafka_offset    BIGINT METADATA FROM 'offset'    VIRTUAL,
kafka_ts        TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
```

只读的列（R）必须标记为 `VIRTUAL`，这样这张表也能用在 `INSERT INTO` 里。

## 下一步

这个作业没有任何“谁新谁旧”的判断：Flink 最后处理到的消息直接覆盖 MongoDB。[01-02 Key ordering and deduplication](../02-key-ordering-and-dedup/README_CN.md) 演示消息迟到或重复时会出什么问题，以及怎么防范。
