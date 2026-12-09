<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# Flink SQL Examples: Kafka → Flink → MongoDB

Hands-on Flink SQL examples built around banking-style data. Each example reads events from Kafka, processes them with a Flink SQL job, and writes the result to MongoDB. Every example comes with its own test data, the job's SQL with comments, and a README with step-by-step commands and the expected result.

```
test data ─(kcat)─► Kafka topic ─► Flink SQL job ─► MongoDB
```

The project is self-contained: one `docker compose` command starts everything the examples need.

## What is Apache Flink

[Apache Flink](https://flink.apache.org/) is an open-source engine for processing data **streams**. A Flink job runs continuously: it reads events as they arrive (from Kafka, databases, files, …), processes them, and writes the results out, typically within milliseconds to seconds. The same engine can also process bounded data (batch).

What makes it suitable for business-critical pipelines:

- **Stateful processing**: a job can remember things between events, such as a running total per account, the latest version of a record, or the events of the last hour. This is called *state*.
- **Fault tolerance**: Flink saves the state and the read positions together in regular *checkpoints*. After a failure the job resumes from the last checkpoint, without losing or double-counting data (see [05 – Fault Tolerance & Recovery](05.%20Fault%20Tolerance%20%26%20Recovery/README.md)).
- **Event time**: results can be based on when an event actually happened, not when it arrived, so late and out-of-order events are handled correctly.
- **Scalability**: a job runs as parallel tasks on a cluster (a *JobManager* coordinates, *TaskManagers* do the work) and scales out by raising the parallelism.

### Three ways to write a Flink job

Flink offers APIs at different levels. Higher levels are shorter to write; lower levels give more control. All of them run on the same engine and can be mixed in one application.

| API | Language | What the code looks like | Best for |
|---|---|---|---|
| **Flink SQL** | SQL | `CREATE TABLE` for sources and sinks, then `INSERT INTO … SELECT …` | Filtering, transforming, joining, aggregating, deduplicating; most pipelines. **Used in sections 01 to 05.** |
| **Table API** | Java, Python (Scala, deprecated) | The same relational operations as SQL, as method calls in code | SQL-style logic inside an application: built up programmatically, unit-tested, combined with other application code. **Used in section [06](06.%20Table%20API/README.md).** |
| **DataStream API** | Java, Python | Operators on streams of objects (`map`, `filter`, `keyBy`, `process`, windows), with direct access to state and timers | Logic SQL cannot express: complex event-driven rules, custom state handling, timers, calls to external services |

**Flink SQL**: the job is plain SQL; Kafka topics and MongoDB collections are tables.

```sql
CREATE TABLE txn (acct_no STRING, amount DECIMAL(17, 2)) WITH ('connector' = 'kafka', ...);
CREATE TABLE account_totals (acct_no STRING, txn_count BIGINT, total_amount DECIMAL(38, 2),
                             PRIMARY KEY (acct_no) NOT ENFORCED) WITH ('connector' = 'mongodb', ...);

INSERT INTO account_totals
SELECT acct_no, COUNT(*), SUM(amount) FROM txn GROUP BY acct_no;
```

**Table API**: the same query, written in Java. SQL and the Table API share one optimizer, so they run the same way.

```java
TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
tEnv.executeSql("CREATE TABLE txn (...) WITH ('connector' = 'kafka', ...)");
tEnv.executeSql("CREATE TABLE account_totals (...) WITH ('connector' = 'mongodb', ...)");

tEnv.from("txn")
    .groupBy($("acct_no"))
    .select($("acct_no"), $("amount").count().as("txn_count"), $("amount").sum().as("total_amount"))
    .executeInsert("account_totals");
```

**DataStream API**: the program works with Java objects and decides itself how each event is handled.

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
KafkaSource<String> source = KafkaSource.<String>builder()
    .setBootstrapServers("broker:9092")
    .setTopics("txn")
    .setStartingOffsets(OffsetsInitializer.earliest())
    .setValueOnlyDeserializer(new SimpleStringSchema())
    .build();

env.fromSource(source, WatermarkStrategy.noWatermarks(), "txn")
   .map(Txn::fromJson)                 // parse each message into an object
   .keyBy(txn -> txn.acctNo)           // one logical stream per account
   .process(new FraudDetector())       // custom logic, with its own state and timers
   .sinkTo(alertSink);
env.execute("fraud-detection");
```

A common approach is to start with Flink SQL and move single steps to the Table API or the DataStream API only when SQL is not enough. The two can be converted into each other (`StreamTableEnvironment.fromDataStream` / `toChangelogStream`). See [Flink's layered APIs](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/overview/) and the [DataStream API fraud detection tutorial](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/try-flink/datastream/).

## Data sources and targets Flink supports

The examples use Kafka as the source and MongoDB as the target, but Flink connects to many more systems out of the box. Every connector below can be used directly from Flink SQL.

<img src="docs/images/flink-connectors.png" alt="Apache Flink data sources and data targets" width="900">

References (official documentation):

- [Flink 1.20 – Table & SQL connectors](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/overview/) (Kafka, Kinesis, Firehose, JDBC, MongoDB, HBase, DynamoDB, Elasticsearch, OpenSearch, Hive, Filesystem)
- [Flink 1.20 – JDBC connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/jdbc/) (MySQL, PostgreSQL, Oracle, SQL Server, Db2, OceanBase)
- [Flink CDC – CDC sources](https://nightlies.apache.org/flink/flink-cdc-docs-stable/docs/connectors/flink-sources/overview/) (MySQL, PostgreSQL, Oracle, SQL Server, Db2, MongoDB, OceanBase, TiDB, Vitess)
- [Flink 1.20 – File systems](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/filesystems/overview/) (local, HDFS, Amazon S3, Azure Storage, Google Cloud Storage)
- [Flink 1.20 – Formats](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/overview/) (CSV, JSON, Avro, Parquet, ORC)
- [Apache Iceberg – Flink](https://iceberg.apache.org/docs/latest/flink/), [Apache Paimon – Flink](https://paimon.apache.org/docs/master/flink/quick-start/), [Apache Hudi – Flink](https://hudi.apache.org/docs/flink-quick-start-guide/)

## Installation

### Prerequisites

- **Docker Desktop** (with Docker Compose v2)
- Optional: a Markdown tool to read the READMEs locally (see [Reading the READMEs](#reading-the-readmes-optional))
- Optional: **MongoDB Compass**, to browse the results
- About 3 GB of free disk space for the images

All commands are run from **this folder** (the one that contains `docker-compose.yml`). They are written for **Windows PowerShell**: open PowerShell (not cmd, the Command Prompt; several commands use PowerShell syntax and fail in cmd), then `cd` to this folder. See [Running on macOS / Linux](#running-on-macos--linux) for the one difference.

### Reading the READMEs (optional)

The READMEs are plain Markdown. They can be read on GitHub, or locally in any Markdown tool that renders tables and follows links between pages, for example:

- **Visual Studio Code** (built-in Markdown preview)
- **Typora**
- **Obsidian**
- **MarkText**
- **IntelliJ IDEA** / other JetBrains IDEs (built-in Markdown preview)
- **Markdown Viewer** extension for Chrome (set-up below)

#### Optional: Markdown Viewer in Chrome

Markdown Viewer renders the files straight from the local disk in Chrome, with working links between pages and a GitHub-like layout. To set it up:

1. Install **[Markdown Viewer](https://chromewebstore.google.com/detail/markdown-viewer/ckkdlimhmcjmikdlpkmbgfkaikojcbjk)** from the Chrome Web Store → **Add to Chrome**.
2. Allow it to open local files: go to `chrome://extensions`, click **Details** under Markdown Viewer, and turn on **Allow access to file URLs**.
3. Open this README in Chrome, e.g. drag `README.md` into a Chrome window, or enter its path in the address bar (`file:///C:/.../examples/README.md`).
4. Click the extension's **m** icon → **THEME** tab, and set:
   - theme: **GITHUB**
   - width: **FULL** (uses the whole window, so wide tables and commands fit)

<img src="docs/images/markdown-viewer-settings.png" alt="Markdown Viewer settings: THEME tab, GITHUB theme, FULL width" width="420">

### Start the environment

```powershell
docker compose up -d --build
```

The first start builds the Flink image (downloading the two connector jars from Maven Central) and pulls the other images, which takes a few minutes.

### Check that it works

```powershell
docker compose ps
```

Expected: `broker`, `kcat`, `mongo`, `kafka-ui`, `jobmanager` and `taskmanager` are running.

| Tool | Address | What it shows |
|---|---|---|
| Flink Web UI | <http://localhost:8081> | Running jobs; should show 1 TaskManager with 3 slots |
| Kafka UI | <http://localhost:8080> | Topics and messages |
| MongoDB | `mongodb://localhost:27017` | Results (connect with Compass, or use `mongosh` in the `mongo` container) |

### Stop or remove the environment

Stop the containers (data is kept):

```powershell
docker compose stop
```

Remove the containers **and all data** (Kafka topics, MongoDB data, Flink checkpoints):

```powershell
docker compose down -v
```

### What runs where

| Container | Purpose |
|---|---|
| `broker` | Kafka 4.0 broker, reachable inside the Docker network as `broker:9092` |
| `kcat` | Command-line Kafka client; this folder is mounted at `/examples`, so it can send the test data files |
| `jobmanager`, `taskmanager` | Flink 1.20 cluster with 3 task slots |
| `sql-client` | Flink SQL client, started on demand with `docker compose run --rm sql-client ...`; this folder is mounted at `/examples` |
| `mongo` | MongoDB 8.0, reachable as `mongo:27017` inside the network and `localhost:27017` from the host machine |
| `kafka-ui` | Kafka web UI on <http://localhost:8080> |

## What's inside

| Example | What it covers |
|---|---|
| [01 – Kafka to MongoDB](01.%20Kafka%20to%20MongoDB/README.md) | The basic pipeline, ordering and deduplication, and CDC, listed below |
| [02 – Routing & Filtering](02.%20Routing%20%26%20Filtering/README.md) | Seven routing and filtering patterns, listed below |
| [03 – Manipulating & Enriching](03.%20Manipulating%20%26%20Enriching/README.md) | Six transformation patterns, listed below |
| [04 – Aggregations](04.%20Aggregations/README.md) | Eight aggregation patterns, state TTL, and watermarks with late data, listed below |
| [05 – Fault Tolerance & Recovery](05.%20Fault%20Tolerance%20%26%20Recovery/README.md) | Checkpoints, restart strategies, savepoints, recovery, monitoring, end-to-end exactly-once, and idempotent writes, listed below |
| [06 – Table API](06.%20Table%20API/README.md) | The same kind of jobs written in Java with the Table API, listed below |

**01 – Kafka to MongoDB** contains:

| Case | What it covers |
|---|---|
| [01 – Basic pipeline](01.%20Kafka%20to%20MongoDB/01-basic-pipeline/README.md) | Kafka source table, MongoDB sink table, `INSERT INTO … SELECT`, upsert by primary key |
| [02 – Key ordering and deduplication](01.%20Kafka%20to%20MongoDB/02-key-ordering-and-dedup/README.md) | Message keys and partitions, ordering per key, keeping only the newest version (Top-N) |
| [03 – CDC with debezium-json](01.%20Kafka%20to%20MongoDB/03-cdc-debezium-json/README.md) | Applying database changes (insert, update, delete) from Debezium to MongoDB; aggregations on a changelog |

**02 – Routing & Filtering** contains:

| Case | What it covers |
|---|---|
| [01 – Split a stream](02.%20Routing%20%26%20Filtering/01-split-stream/README.md) | One stream into several with `EXECUTE STATEMENT SET` |
| [02 – Merge streams](02.%20Routing%20%26%20Filtering/02-merge-streams/README.md) | Several differently-shaped streams into one with `UNION ALL` |
| [03 – Interval join](02.%20Routing%20%26%20Filtering/03-interval-join/README.md) | Joining two streams within a time range; event time and watermarks |
| [04 – Filter](02.%20Routing%20%26%20Filtering/04-filter/README.md) | `WHERE`, `IN`, `LIKE`, and NULL handling with `COALESCE` |
| [05 – Deduplicate](02.%20Routing%20%26%20Filtering/05-deduplicate/README.md) | Removing repeated events with `ROW_NUMBER() … WHERE rn = 1` |
| [06 – Deduplicate per window](02.%20Routing%20%26%20Filtering/06-deduplicate-per-window/README.md) | Tumbling windows (`TUMBLE`) combined with deduplication |
| [07 – MATCH_RECOGNIZE](02.%20Routing%20%26%20Filtering/07-match-recognize/README.md) | Detecting a sequence of events (pattern matching) |

**03 – Manipulating & Enriching** contains:

| Case | What it covers |
|---|---|
| [01 – Sort events](03.%20Manipulating%20%26%20Enriching/01-sort-events/README.md) | Re-ordering out-of-order events by event time |
| [02 – Handle timestamps](03.%20Manipulating%20%26%20Enriching/02-handle-timestamps/README.md) | Epoch and AS400 `CYYMMDD` dates; `TIMESTAMP` vs `TIMESTAMP_LTZ`; time zones |
| [03 – Fetch prior events](03.%20Manipulating%20%26%20Enriching/03-fetch-prior-events/README.md) | The previous event of the same key with `LAG` |
| [04 – Handle maps](03.%20Manipulating%20%26%20Enriching/04-handle-maps/README.md) | `MAP` columns, key access, `MAP_KEYS`, building maps |
| [05 – Expand arrays](03.%20Manipulating%20%26%20Enriching/05-expand-arrays/README.md) | One row per array element with `CROSS JOIN UNNEST` |
| [06 – UDF](03.%20Manipulating%20%26%20Enriching/06-udf/README.md) | Writing, building and using a Java user-defined function |

**04 – Aggregations** contains:

| Case | What it covers |
|---|---|
| [01 – Count by key](04.%20Aggregations/01-count-by-key/README.md) | Continuously updated `GROUP BY` results |
| [02 – Min / max by key](04.%20Aggregations/02-min-max-by-key/README.md) | `MIN` / `MAX` per key |
| [03 – Tumbling windows](04.%20Aggregations/03-tumbling-windows/README.md) | Fixed, non-overlapping windows with `TUMBLE` |
| [04 – Hopping windows](04.%20Aggregations/04-hopping-windows/README.md) | Overlapping windows with `HOP` |
| [05 – Cumulating windows](04.%20Aggregations/05-cumulating-windows/README.md) | Running totals per period with `CUMULATE` |
| [06 – OVER aggregations](04.%20Aggregations/06-over-aggregations/README.md) | An aggregate over the preceding time range, for every event |
| [07 – Top-N](04.%20Aggregations/07-top-n/README.md) | A continuously updated ranking |
| [08 – Top-N per window](04.%20Aggregations/08-top-n-per-window/README.md) | A ranking per time window |
| [09 – State TTL](04.%20Aggregations/09-state-ttl/README.md) | Letting Flink forget keys that are no longer updated, and what that costs |
| [10 – Watermarks and late data](04.%20Aggregations/10-watermark-late-data/README.md) | When window results are emitted, catching late events with `CURRENT_WATERMARK`, idle Kafka partitions |

**05 – Fault Tolerance & Recovery** contains:

| Case | What it covers |
|---|---|
| [01 – Checkpoint and automatic restart](05.%20Fault%20Tolerance%20%26%20Recovery/01-checkpoint-auto-restart/README.md) | A TaskManager crash: restart from the latest checkpoint without losing or double-counting data |
| [02 – Restart strategy](05.%20Fault%20Tolerance%20%26%20Recovery/02-restart-strategy/README.md) | A poison message, restart strategies, and a dead letter collection with `TRY_CAST` |
| [03 – Savepoint: stop and resume](05.%20Fault%20Tolerance%20%26%20Recovery/03-savepoint-stop-resume/README.md) | Stopping a job on purpose and resuming it with its state |
| [04 – Resume from a checkpoint](05.%20Fault%20Tolerance%20%26%20Recovery/04-resume-from-checkpoint/README.md) | A JobManager crash without HA: resuming from a retained checkpoint by hand |
| [05 – Monitoring and troubleshooting](05.%20Fault%20Tolerance%20%26%20Recovery/05-monitoring-troubleshooting/README.md) | A job that falls behind: consumer lag, backpressure, slow checkpoints, finding and fixing the bottleneck |
| [06 – End-to-end exactly-once](05.%20Fault%20Tolerance%20%26%20Recovery/06-end-to-end-exactly-once/README.md) | At-least-once vs exactly-once Kafka output after a crash; Kafka transactions and `read_committed` |
| [07 – Idempotent writes](05.%20Fault%20Tolerance%20%26%20Recovery/07-idempotent-writes/README.md) | Rows written again after a crash: no primary key vs a key from the data vs a generated key |

**06 – Table API** contains:

| Case | What it covers |
|---|---|
| [01 – Basic pipeline](06.%20Table%20API/01-basic-pipeline/README.md) | Tables defined in Java (`TableDescriptor`), `filter`, `select`, `ifThenElse` |
| [02 – Aggregations](06.%20Table%20API/02-aggregations/README.md) | `groupBy` running totals, a `Tumble` window, two outputs in one job with a `StatementSet` |
| [03 – Mixing SQL and the Table API](06.%20Table%20API/03-mix-sql-and-table-api/README.md) | SQL and Table API in one program, in both directions; a Java function in the same file |

## Project layout

```
examples/
├── docker-compose.yml          # Kafka, Flink, MongoDB, kcat, Kafka UI
├── docker/flink/Dockerfile     # Flink 1.20 image with the Kafka and MongoDB SQL connectors
├── docs/images/                # screenshots used in the READMEs
├── 01. Kafka to MongoDB/
├── 02. Routing & Filtering/
├── 03. Manipulating & Enriching/
├── 04. Aggregations/
├── 05. Fault Tolerance & Recovery/
└── 06. Table API/              # Java programs; Dockerfile builds them into one jar
```

Each example folder contains `job.sql` (the Flink SQL job), `data/` (test messages) and its README. The UDF case (03-06) also has a `udf/` folder with the Java source and a Dockerfile that builds the jar. The monitoring case (05-05) has no `data/` folder: its test data comes from `generate.sql`, a Flink job that generates transactions continuously. The Table API cases (06) have a `.java` file instead of `job.sql`; the `Dockerfile` of the section compiles them into one jar.

## How every example runs

Each example README has the exact commands. They always follow the same 4 steps:

1. **Send test data to Kafka** with kcat, which reads the file from the mounted folder:
   ```powershell
   docker exec kcat kcat -b broker:9092 -t loan-account -P -l "/examples/01. Kafka to MongoDB/01-basic-pipeline/data/loan-account.txt"
   ```
2. **Submit the Flink SQL job**:
   ```powershell
   docker compose run --rm sql-client bin/sql-client.sh -f "/examples/01. Kafka to MongoDB/01-basic-pipeline/job.sql"
   ```
3. **Check the result in MongoDB**, with Compass or with `mongosh`:
   ```powershell
   'db.getSiblingDB("bank").loan_account.find().forEach(d => printjson(d))' | docker exec -i mongo mongosh --quiet
   ```
4. **Stop the job** in the Flink Web UI (open the job → **Cancel Job**).

> ⚠️ The Flink cluster has **3 slots** and every running job uses one. Cancel jobs that are no longer needed; otherwise new jobs stay in CREATED / SCHEDULED.

To explore interactively, start the SQL client without `-f`:

```powershell
docker compose run --rm sql-client
```

## Running on macOS / Linux

The commands are the same, except for the MongoDB queries, which pipe a PowerShell string into `mongosh`. In bash / zsh, put `echo` in front:

```bash
echo 'db.getSiblingDB("bank").loan_account.find().forEach(d => printjson(d))' | docker exec -i mongo mongosh --quiet
```

## Versions

| Component | Version |
|---|---|
| Apache Flink | 1.20.2 |
| Flink Kafka SQL connector | 3.4.0-1.20 (built into the Flink image) |
| Flink MongoDB SQL connector | 2.0.0-1.20.0 (built into the Flink image) |
| Apache Kafka | 4.0.0 |
| MongoDB | 8.0 |

### Why Flink 1.20 and not 2.x

The examples write to MongoDB, and the official Flink MongoDB connector does not support Flink 2.x yet:

- The [Flink 2.3 MongoDB connector page](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/mongodb/) says, under *Dependencies*: "There is no connector (yet) available for Flink version 2.3."
- On the [Flink downloads page](https://flink.apache.org/downloads/), the latest *Apache Flink MongoDB Connector 2.0.0* is listed as compatible with Flink **1.19.x and 1.20.x** only.
- On Maven Central, the newest [`flink-sql-connector-mongodb`](https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-mongodb/) is `2.0.0-1.20.0` (the part after the dash is the Flink version). The Kafka connector, by contrast, already has `5.1.0-2.3`.

Flink 1.20 is therefore the newest version that has both the Kafka and the MongoDB connector. The Flink CDC `mongodb-cdc` connector is not a replacement here: it only reads changes from MongoDB and cannot write to it. When a MongoDB connector for Flink 2.x is released (check the "compatible with" line on the downloads page), the examples can be upgraded.

## Further reading

- [Apache Flink 101](https://developer.confluent.io/courses/apache-flink/intro/) – a short video course on Flink concepts
- [Learn Flink: Hands-On Training](https://nightlies.apache.org/flink/flink-docs-stable/docs/learn-flink/overview/) – official Flink training
- [Confluent Flink SQL tutorials](https://developer.confluent.io/tutorials/#flink) – more Flink SQL patterns
