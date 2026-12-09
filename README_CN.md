<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# Flink SQL 示例：Kafka → Flink → MongoDB

一组可以动手运行的 Flink SQL 示例，使用银行场景的数据。每个示例都从 Kafka 读取事件，用 Flink SQL 作业处理，再把结果写入 MongoDB。每个示例都附带测试数据、带注释的 SQL 作业，以及一份写明每一步命令和预期结果的 README。

```
测试数据 ─(kcat)─► Kafka topic ─► Flink SQL 作业 ─► MongoDB
```

本项目是独立的：一条 `docker compose` 命令就能启动示例需要的所有组件。

## Apache Flink 是什么

[Apache Flink](https://flink.apache.org/) 是一个开源的**流处理**引擎。Flink 作业会一直运行：事件一到达（来自 Kafka、数据库、文件等）就读取、处理，再把结果写出去，延迟通常在毫秒到秒级。同一个引擎也能处理有边界的数据（批处理）。

它适合用在关键业务的数据链路上，主要因为：

- **有状态的计算**：作业可以在事件之间记住信息，比如每个账户的累计金额、一条记录的最新版本、最近一小时的事件。这些叫做*状态（state）*。
- **容错**：Flink 定期把状态和读取位置一起保存成 *checkpoint*。故障后作业从最近的 checkpoint 恢复，数据不丢也不重复计算（见 [05 – Fault Tolerance & Recovery](05.%20Fault%20Tolerance%20%26%20Recovery/README_CN.md)）。
- **事件时间**：结果可以按事件实际发生的时间计算，而不是到达的时间，所以迟到、乱序的事件也能正确处理。
- **可扩展**：作业以并行任务的方式运行在集群上（*JobManager* 负责协调，*TaskManager* 负责执行），提高并行度就能横向扩展。

### 编写 Flink 作业的三种方式

Flink 提供不同层次的 API。层次越高，写起来越简短；层次越低，控制越精细。它们都运行在同一个引擎上，也可以在一个应用里混合使用。

| API | 语言 | 写什么 | 适合 |
|---|---|---|---|
| **Flink SQL** | SQL | 用 `CREATE TABLE` 定义数据源和目标，再写 `INSERT INTO … SELECT …` | 过滤、转换、关联、聚合、去重，大多数数据链路。**01 到 05 章用的都是它。** |
| **Table API** | Java、Python（Scala 已弃用） | 和 SQL 一样的关系型操作，写成代码里的方法调用 | 在应用程序里写 SQL 风格的逻辑：可以用代码动态拼装、做单元测试、和应用的其他代码结合。**第 [06](06.%20Table%20API/README_CN.md) 章用的是它。** |
| **DataStream API** | Java、Python | 对对象流做操作（`map`、`filter`、`keyBy`、`process`、窗口），可以直接使用状态和定时器 | SQL 表达不了的逻辑：复杂的事件驱动规则、自定义状态处理、定时器、调用外部服务 |

**Flink SQL**：作业就是普通的 SQL，Kafka topic 和 MongoDB 集合都是表。

```sql
CREATE TABLE txn (acct_no STRING, amount DECIMAL(17, 2)) WITH ('connector' = 'kafka', ...);
CREATE TABLE account_totals (acct_no STRING, txn_count BIGINT, total_amount DECIMAL(38, 2),
                             PRIMARY KEY (acct_no) NOT ENFORCED) WITH ('connector' = 'mongodb', ...);

INSERT INTO account_totals
SELECT acct_no, COUNT(*), SUM(amount) FROM txn GROUP BY acct_no;
```

**Table API**：同样的查询，用 Java 写。SQL 和 Table API 共用同一个优化器，运行方式完全一样。

```java
TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
tEnv.executeSql("CREATE TABLE txn (...) WITH ('connector' = 'kafka', ...)");
tEnv.executeSql("CREATE TABLE account_totals (...) WITH ('connector' = 'mongodb', ...)");

tEnv.from("txn")
    .groupBy($("acct_no"))
    .select($("acct_no"), $("amount").count().as("txn_count"), $("amount").sum().as("total_amount"))
    .executeInsert("account_totals");
```

**DataStream API**：处理的是 Java 对象，每个事件怎么处理完全由程序决定。

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
KafkaSource<String> source = KafkaSource.<String>builder()
    .setBootstrapServers("broker:9092")
    .setTopics("txn")
    .setStartingOffsets(OffsetsInitializer.earliest())
    .setValueOnlyDeserializer(new SimpleStringSchema())
    .build();

env.fromSource(source, WatermarkStrategy.noWatermarks(), "txn")
   .map(Txn::fromJson)                 // 把每条消息解析成对象
   .keyBy(txn -> txn.acctNo)           // 每个账户一条逻辑流
   .process(new FraudDetector())       // 自己的逻辑，带自己的状态和定时器
   .sinkTo(alertSink);
env.execute("fraud-detection");
```

常见的做法是先用 Flink SQL，只有 SQL 不够用时，才把个别步骤换成 Table API 或 DataStream API。两者之间可以互相转换（`StreamTableEnvironment.fromDataStream` / `toChangelogStream`）。参考 [Flink 的分层 API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/overview/) 和 [DataStream API 反欺诈入门教程](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/try-flink/datastream/)。

## Flink 支持的数据源和数据目标

示例里用 Kafka 作为数据源、MongoDB 作为数据目标，但 Flink 自带的连接器还能对接很多其他系统。下图里的每一个连接器都可以直接在 Flink SQL 里使用。

<img src="docs/images/flink-connectors.png" alt="Apache Flink 的数据源和数据目标" width="900">

参考资料（官方文档）：

- [Flink 1.20 – Table & SQL connectors](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/overview/)（Kafka、Kinesis、Firehose、JDBC、MongoDB、HBase、DynamoDB、Elasticsearch、OpenSearch、Hive、Filesystem）
- [Flink 1.20 – JDBC connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/jdbc/)（MySQL、PostgreSQL、Oracle、SQL Server、Db2、OceanBase）
- [Flink CDC – CDC sources](https://nightlies.apache.org/flink/flink-cdc-docs-stable/docs/connectors/flink-sources/overview/)（MySQL、PostgreSQL、Oracle、SQL Server、Db2、MongoDB、OceanBase、TiDB、Vitess）
- [Flink 1.20 – File systems](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/filesystems/overview/)（本地文件、HDFS、Amazon S3、Azure Storage、Google Cloud Storage）
- [Flink 1.20 – Formats](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/overview/)（CSV、JSON、Avro、Parquet、ORC）
- [Apache Iceberg – Flink](https://iceberg.apache.org/docs/latest/flink/)、[Apache Paimon – Flink](https://paimon.apache.org/docs/master/flink/quick-start/)、[Apache Hudi – Flink](https://hudi.apache.org/docs/flink-quick-start-guide/)

## 安装

### 前提条件

- **Docker Desktop**（带 Docker Compose v2）
- 可选：一个 Markdown 工具，用来在本地阅读 README（见[阅读 README](#阅读-readme可选)）
- 可选：**MongoDB Compass**，用来查看结果
- 大约 3 GB 磁盘空间，用于存放镜像

所有命令都在**本文件夹**（包含 `docker-compose.yml` 的目录）执行。命令按 **Windows PowerShell** 编写：请打开 PowerShell（不要用 cmd 命令提示符，有些命令用了 PowerShell 的语法，在 cmd 里会出错），再 `cd` 到本文件夹。macOS / Linux 唯一的区别见[在 macOS / Linux 上运行](#在-macos--linux-上运行)。

### 阅读 README（可选）

README 都是普通的 Markdown 文件。可以直接在 GitHub 上看，也可以用任何能渲染表格、能点击页面间链接的 Markdown 工具打开本地文件，例如：

- **Visual Studio Code**（自带 Markdown 预览）
- **Typora**
- **Obsidian**
- **MarkText**
- **IntelliJ IDEA** 等 JetBrains IDE（自带 Markdown 预览）
- Chrome 的 **Markdown Viewer** 扩展（设置方法见下）

#### 可选：在 Chrome 里用 Markdown Viewer

Markdown Viewer 直接在 Chrome 里渲染本机的文件，页面之间的链接可以点击，排版接近 GitHub。设置方法：

1. 在 Chrome 网上应用店安装 **[Markdown Viewer](https://chromewebstore.google.com/detail/markdown-viewer/ckkdlimhmcjmikdlpkmbgfkaikojcbjk)** → **添加至 Chrome**。
2. 允许它打开本地文件：打开 `chrome://extensions`，在 Markdown Viewer 下点 **详情**，打开 **允许访问文件网址**。
3. 在 Chrome 里打开这个 README，比如把 `README_CN.md` 拖进 Chrome 窗口，或者在地址栏输入它的路径（`file:///C:/.../examples/README_CN.md`）。
4. 点扩展的 **m** 图标 → **THEME** 标签页，设置：
   - 主题：**GITHUB**
   - 宽度：**FULL**（使用整个窗口宽度，较宽的表格和命令也能完整显示）

<img src="docs/images/markdown-viewer-settings.png" alt="Markdown Viewer 设置：THEME 标签页、GITHUB 主题、FULL 宽度" width="420">

### 启动环境

```powershell
docker compose up -d --build
```

第一次启动会构建 Flink 镜像（从 Maven Central 下载两个 connector jar）并下载其它镜像，需要几分钟。

### 确认环境正常

```powershell
docker compose ps
```

应该能看到 `broker`、`kcat`、`mongo`、`kafka-ui`、`jobmanager`、`taskmanager` 都在运行。

| 工具 | 地址 | 用途 |
|---|---|---|
| Flink Web UI | <http://localhost:8081> | 查看运行中的作业；应显示 1 个 TaskManager、3 个 slot |
| Kafka UI | <http://localhost:8080> | 查看 topic 和消息 |
| MongoDB | `mongodb://localhost:27017` | 查看结果（用 Compass 连接，或在 `mongo` 容器里用 `mongosh`） |

### 停止或删除环境

停止容器（数据保留）：

```powershell
docker compose stop
```

删除容器**和所有数据**（Kafka topic、MongoDB 数据、Flink checkpoint）：

```powershell
docker compose down -v
```

### 各个容器的作用

| 容器 | 用途 |
|---|---|
| `broker` | Kafka 4.0 broker，在 Docker 网络内的地址是 `broker:9092` |
| `kcat` | Kafka 命令行客户端；本文件夹挂载在 `/examples`，所以可以直接发送测试数据文件 |
| `jobmanager`、`taskmanager` | Flink 1.20 集群，3 个 task slot |
| `sql-client` | Flink SQL client，用 `docker compose run --rm sql-client ...` 按需启动；本文件夹挂载在 `/examples` |
| `mongo` | MongoDB 8.0，网络内地址 `mongo:27017`，本机访问用 `localhost:27017` |
| `kafka-ui` | Kafka 网页界面，<http://localhost:8080> |

## 包含哪些示例

| 示例 | 学什么 |
|---|---|
| [01 – Kafka to MongoDB](01.%20Kafka%20to%20MongoDB/README_CN.md) | 最基本的链路、顺序与去重，以及 CDC，见下表 |
| [02 – Routing & Filtering](02.%20Routing%20%26%20Filtering/README_CN.md) | 7 种路由与过滤模式，见下表 |
| [03 – Manipulating & Enriching](03.%20Manipulating%20%26%20Enriching/README_CN.md) | 6 种流的加工方式，见下表 |
| [04 – Aggregations](04.%20Aggregations/README_CN.md) | 8 种聚合方式、状态 TTL、watermark 和迟到数据，见下表 |
| [05 – Fault Tolerance & Recovery](05.%20Fault%20Tolerance%20%26%20Recovery/README_CN.md) | Checkpoint、重启策略、savepoint、故障恢复、监控、端到端 exactly-once 和幂等写入，见下表 |
| [06 – Table API](06.%20Table%20API/README_CN.md) | 同类的作业，改用 Java 和 Table API 来写，见下表 |

**01 – Kafka to MongoDB** 包含：

| Case | 学什么 |
|---|---|
| [01 – Basic pipeline](01.%20Kafka%20to%20MongoDB/01-basic-pipeline/README_CN.md) | Kafka source 表、MongoDB sink 表、`INSERT INTO … SELECT`、按主键 upsert |
| [02 – Key ordering and deduplication](01.%20Kafka%20to%20MongoDB/02-key-ordering-and-dedup/README_CN.md) | 消息 key 与分区、按 key 保证顺序、只保留最新版本（Top-N） |
| [03 – CDC with debezium-json](01.%20Kafka%20to%20MongoDB/03-cdc-debezium-json/README_CN.md) | 把 Debezium 捕获的数据库变更（新增、修改、删除）应用到 MongoDB；在 changelog 上做聚合 |

**02 – Routing & Filtering** 包含：

| Case | 学什么 |
|---|---|
| [01 – 拆分](02.%20Routing%20%26%20Filtering/01-split-stream/README_CN.md) | 用 `EXECUTE STATEMENT SET` 把一条流拆成多条 |
| [02 – 合并](02.%20Routing%20%26%20Filtering/02-merge-streams/README_CN.md) | 用 `UNION ALL` 把结构不同的多条流合成一条 |
| [03 – Interval join](02.%20Routing%20%26%20Filtering/03-interval-join/README_CN.md) | 两条流按时间区间关联；事件时间与 watermark |
| [04 – 过滤](02.%20Routing%20%26%20Filtering/04-filter/README_CN.md) | `WHERE`、`IN`、`LIKE`，以及用 `COALESCE` 处理 NULL |
| [05 – 去重](02.%20Routing%20%26%20Filtering/05-deduplicate/README_CN.md) | 用 `ROW_NUMBER() … WHERE rn = 1` 去掉重复事件 |
| [06 – 窗口内去重](02.%20Routing%20%26%20Filtering/06-deduplicate-per-window/README_CN.md) | 滚动窗口（`TUMBLE`）加去重 |
| [07 – MATCH_RECOGNIZE](02.%20Routing%20%26%20Filtering/07-match-recognize/README_CN.md) | 识别事件序列（模式匹配） |

**03 – Manipulating & Enriching** 包含：

| Case | 学什么 |
|---|---|
| [01 – 事件排序](03.%20Manipulating%20%26%20Enriching/01-sort-events/README_CN.md) | 把乱序的事件按事件时间重新排好 |
| [02 – 时间处理](03.%20Manipulating%20%26%20Enriching/02-handle-timestamps/README_CN.md) | epoch 和 AS400 `CYYMMDD` 日期；`TIMESTAMP` 与 `TIMESTAMP_LTZ`；时区 |
| [03 – 取上一条事件](03.%20Manipulating%20%26%20Enriching/03-fetch-prior-events/README_CN.md) | 用 `LAG` 取同一个 key 的上一条事件 |
| [04 – Map 处理](03.%20Manipulating%20%26%20Enriching/04-handle-maps/README_CN.md) | `MAP` 列、按 key 取值、`MAP_KEYS`、构造 map |
| [05 – 数组展开](03.%20Manipulating%20%26%20Enriching/05-expand-arrays/README_CN.md) | 用 `CROSS JOIN UNNEST` 让数组每个元素变成一行 |
| [06 – UDF](03.%20Manipulating%20%26%20Enriching/06-udf/README_CN.md) | 编写、编译和使用 Java 自定义函数 |

**04 – Aggregations** 包含：

| Case | 学什么 |
|---|---|
| [01 – 按 key 计数](04.%20Aggregations/01-count-by-key/README_CN.md) | 持续更新的 `GROUP BY` 结果 |
| [02 – 按 key 取最小 / 最大值](04.%20Aggregations/02-min-max-by-key/README_CN.md) | 按 key 的 `MIN` / `MAX` |
| [03 – 滚动窗口](04.%20Aggregations/03-tumbling-windows/README_CN.md) | 用 `TUMBLE` 做固定、不重叠的窗口 |
| [04 – 滑动窗口](04.%20Aggregations/04-hopping-windows/README_CN.md) | 用 `HOP` 做重叠的窗口 |
| [05 – 累积窗口](04.%20Aggregations/05-cumulating-windows/README_CN.md) | 用 `CUMULATE` 做按周期累计 |
| [06 – OVER 聚合](04.%20Aggregations/06-over-aggregations/README_CN.md) | 为每条事件计算它之前一段时间内的聚合值 |
| [07 – Top-N](04.%20Aggregations/07-top-n/README_CN.md) | 持续更新的排名 |
| [08 – 窗口内 Top-N](04.%20Aggregations/08-top-n-per-window/README_CN.md) | 每个时间窗口内的排名 |
| [09 – 状态 TTL](04.%20Aggregations/09-state-ttl/README_CN.md) | 让 Flink 忘掉不再更新的 key，以及这样做的代价 |
| [10 – Watermark 和迟到数据](04.%20Aggregations/10-watermark-late-data/README_CN.md) | 窗口结果什么时候输出，用 `CURRENT_WATERMARK` 捕获迟到事件，空闲的 Kafka 分区 |

**05 – Fault Tolerance & Recovery** 包含：

| Case | 学什么 |
|---|---|
| [01 – Checkpoint 与自动重启](05.%20Fault%20Tolerance%20%26%20Recovery/01-checkpoint-auto-restart/README_CN.md) | TaskManager 崩溃：从最近的 checkpoint 重启，数据不丢也不重复计数 |
| [02 – 重启策略](05.%20Fault%20Tolerance%20%26%20Recovery/02-restart-strategy/README_CN.md) | 毒消息、重启策略，以及用 `TRY_CAST` 做死信集合 |
| [03 – Savepoint：停止与恢复](05.%20Fault%20Tolerance%20%26%20Recovery/03-savepoint-stop-resume/README_CN.md) | 主动停止作业，再带着状态恢复 |
| [04 – 从 checkpoint 恢复](05.%20Fault%20Tolerance%20%26%20Recovery/04-resume-from-checkpoint/README_CN.md) | 没有 HA 时 JobManager 崩溃：手动从保留的 checkpoint 恢复 |
| [05 – 监控和排查](05.%20Fault%20Tolerance%20%26%20Recovery/05-monitoring-troubleshooting/README_CN.md) | 作业越来越落后：consumer lag、反压、变慢的 checkpoint，找到并修复瓶颈 |
| [06 – 端到端 exactly-once](05.%20Fault%20Tolerance%20%26%20Recovery/06-end-to-end-exactly-once/README_CN.md) | 崩溃后 at-least-once 和 exactly-once 的 Kafka 输出对比；Kafka 事务和 `read_committed` |
| [07 – 幂等写入](05.%20Fault%20Tolerance%20%26%20Recovery/07-idempotent-writes/README_CN.md) | 崩溃后重新写入的行：没有主键、主键来自数据、主键在处理时生成，三种情况的对比 |

**06 – Table API** 包含：

| case | 内容 |
|---|---|
| [01 – 基础管道](06.%20Table%20API/01-basic-pipeline/README_CN.md) | 用 Java 定义表（`TableDescriptor`）、`filter`、`select`、`ifThenElse` |
| [02 – 聚合](06.%20Table%20API/02-aggregations/README_CN.md) | `groupBy` 累计、`Tumble` 窗口、用 `StatementSet` 把两个输出放在一个作业里 |
| [03 – 混用 SQL 和 Table API](06.%20Table%20API/03-mix-sql-and-table-api/README_CN.md) | 一个程序里双向混用 SQL 和 Table API；同一个文件里的 Java 函数 |

## 目录结构

```
examples/
├── docker-compose.yml          # Kafka、Flink、MongoDB、kcat、Kafka UI
├── docker/flink/Dockerfile     # 带 Kafka 和 MongoDB SQL connector 的 Flink 1.20 镜像
├── docs/images/                # README 里用到的截图
├── 01. Kafka to MongoDB/
├── 02. Routing & Filtering/
├── 03. Manipulating & Enriching/
├── 04. Aggregations/
├── 05. Fault Tolerance & Recovery/
└── 06. Table API/              # Java 程序；Dockerfile 把它们编译成一个 jar
```

每个示例文件夹里有 `job.sql`（Flink SQL 作业）、`data/`（测试消息）和它的 README。UDF 的 case（03-06）还有一个 `udf/` 文件夹，里面是 Java 源码和用来编译 jar 的 Dockerfile。监控的 case（05-05）没有 `data/` 文件夹：它的测试数据来自 `generate.sql`，一个持续生成交易的 Flink 作业。Table API 的 case（06）用 `.java` 文件代替 `job.sql`，由这一章的 `Dockerfile` 编译成一个 jar。

## 每个示例的运行方式

每个示例的 README 里都有完整命令，步骤都是同样的 4 步：

1. **往 Kafka 发测试数据**：kcat 直接读取挂载目录里的文件。
   ```powershell
   docker exec kcat kcat -b broker:9092 -t loan-account -P -l "/examples/01. Kafka to MongoDB/01-basic-pipeline/data/loan-account.txt"
   ```
2. **提交 Flink SQL 作业**：
   ```powershell
   docker compose run --rm sql-client bin/sql-client.sh -f "/examples/01. Kafka to MongoDB/01-basic-pipeline/job.sql"
   ```
3. **在 MongoDB 里看结果**，用 Compass 或 `mongosh`：
   ```powershell
   'db.getSiblingDB("bank").loan_account.find().forEach(d => printjson(d))' | docker exec -i mongo mongosh --quiet
   ```
4. **停止作业**：在 Flink Web UI 里点进作业 → **Cancel Job**。

> ⚠️ Flink 集群只有 **3 个 slot**，每个运行中的作业占 1 个。不用的作业要 Cancel 掉，否则新作业会一直卡在 CREATED / SCHEDULED 状态。

想交互式地试 SQL，可以不带 `-f` 启动 SQL client：

```powershell
docker compose run --rm sql-client
```

## 在 macOS / Linux 上运行

命令都一样，只有 MongoDB 查询不同：它们是把 PowerShell 字符串通过管道传给 `mongosh`。在 bash / zsh 里，前面加上 `echo`：

```bash
echo 'db.getSiblingDB("bank").loan_account.find().forEach(d => printjson(d))' | docker exec -i mongo mongosh --quiet
```

## 版本

| 组件 | 版本 |
|---|---|
| Apache Flink | 1.20.2 |
| Flink Kafka SQL connector | 3.4.0-1.20（已打包进 Flink 镜像） |
| Flink MongoDB SQL connector | 2.0.0-1.20.0（已打包进 Flink 镜像） |
| Apache Kafka | 4.0.0 |
| MongoDB | 8.0 |

### 为什么用 Flink 1.20，而不是 2.x

示例要把结果写入 MongoDB，而官方的 Flink MongoDB 连接器目前还不支持 Flink 2.x：

- [Flink 2.3 的 MongoDB 连接器文档](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/mongodb/)在 *Dependencies* 一节写的是："There is no connector (yet) available for Flink version 2.3."
- [Flink 官网下载页](https://flink.apache.org/downloads/)上，最新的 *Apache Flink MongoDB Connector 2.0.0* 标注的兼容版本只有 Flink **1.19.x 和 1.20.x**。
- Maven Central 上最新的 [`flink-sql-connector-mongodb`](https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-mongodb/) 是 `2.0.0-1.20.0`（横杠后面是对应的 Flink 版本）。作为对比，Kafka 连接器已经有 `5.1.0-2.3`。

所以 Flink 1.20 是目前同时有 Kafka 和 MongoDB 连接器的最新版本。Flink CDC 的 `mongodb-cdc` 不能替代：它只能从 MongoDB 读取变更，不能写入 MongoDB。等 MongoDB 连接器发布了支持 Flink 2.x 的版本（看下载页上 "compatible with" 那一行），示例就可以升级。

## 延伸阅读

- [Apache Flink 101](https://developer.confluent.io/courses/apache-flink/intro/)：简短的 Flink 概念视频课程
- [Learn Flink: Hands-On Training](https://nightlies.apache.org/flink/flink-docs-stable/docs/learn-flink/overview/)：Flink 官方培训
- [Confluent Flink SQL 教程](https://developer.confluent.io/tutorials/#flink)：更多 Flink SQL 模式
