<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 01-01 Basic pipeline: Kafka → MongoDB

[⬆ Examples home](../../README.md) | [01. Kafka to MongoDB](../README.md)

The starting point for all the other examples: Flink reads JSON messages from a Kafka topic → filters / transforms them → upserts them into MongoDB. No CDC yet; the messages are plain JSON.

```
kcat (simulated upstream system) ──► Kafka: loan-account ──► Flink SQL job ──► MongoDB: bank.loan_account
```

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job; **start here**, every step is commented |
| [data/loan-account.txt](data/loan-account.txt) | 5 test messages: 3 valid, 1 with status `TEST` (filtered out), 1 that is not JSON (skipped) |
| [data/loan-account-update.txt](data/loan-account-update.txt) | One update for LN0001, used to show the upsert |

The environment must be running; see [Installation](../../README.md#installation).

## job.sql does only 3 things

1. **CREATE TABLE (Kafka source)**: tells Flink which topic to read, that messages are JSON, and which fields they have. Creating the table reads no data.
2. **CREATE TABLE (MongoDB sink)**: tells Flink which database and collection to write to.
   With `PRIMARY KEY (acct_no)` the sink runs in **upsert mode**: the `acct_no` value becomes the MongoDB `_id`, and a newer message for the same account **overwrites** the old document instead of adding another one.
3. **INSERT INTO … SELECT …**: the actual job. Once submitted it **keeps running** on the Flink cluster and processes each Kafka message as it arrives.

The core idea of Flink SQL: **treat both the Kafka topic and the MongoDB collection as "tables"; the job is one `INSERT INTO target SELECT … FROM source`.**

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

**1. Send the test messages to Kafka**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account -P -l "/examples/01. Kafka to MongoDB/01-basic-pipeline/data/loan-account.txt"
```

The messages are also visible in **Kafka UI**: <http://localhost:8080> → Topics → `loan-account` → Messages.

**2. Submit the Flink SQL job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/01. Kafka to MongoDB/01-basic-pipeline/job.sql"
```

Success looks like `SQL update statement has been successfully submitted to the cluster` followed by a Job ID.
In the Flink Web UI <http://localhost:8081>, the job `example-01-kafka-to-mongodb` is RUNNING.

**3. Check the result in MongoDB**

```powershell
'db.getSiblingDB("bank").loan_account.find().forEach(d => printjson(d))' | docker exec -i mongo mongosh --quiet
```

Expected: 3 documents (LN0001, LN0002, LN0003). `loan_type` is upper-cased, there is a calculated field `repaid_amt`, and amounts are `Decimal128`.
The `TEST` message was removed by WHERE; the `this is not json` line was skipped because of `json.ignore-parse-errors`.

**4. Show the upsert: send an update for LN0001**

```powershell
docker exec kcat kcat -b broker:9092 -t loan-account -P -l "/examples/01. Kafka to MongoDB/01-basic-pipeline/data/loan-account-update.txt"
```

```powershell
'print("count=" + db.getSiblingDB("bank").loan_account.countDocuments()); printjson(db.getSiblingDB("bank").loan_account.findOne({_id:"LN0001"}))' | docker exec -i mongo mongosh --quiet
```

Expected: still **3** documents; LN0001's `outstanding_bal` is now 415000.00 and `repaid_amt` is 85000.00.

**5. Stop the job**

In the Flink Web UI, open the job → **Cancel Job** (top right).
(Until it is stopped, the job keeps running and waiting for new messages; that is normal for stream processing.)

## Reference: Kafka table options

The `WITH (...)` part of the Kafka source table in [job.sql](job.sql):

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

| Option | Value here | Meaning |
|---|---|---|
| `connector` | `kafka` | Which connector this table uses |
| `topic` | `loan-account` | The topic to read |
| `properties.bootstrap.servers` | `broker:9092` | Kafka brokers to connect to (comma-separated) |
| `properties.group.id` | `example-01` | Kafka consumer group; Flink commits the offsets it has read under this group |
| `scan.startup.mode` | `earliest-offset` | Start from the first message in the topic |
| `format` | `json` | Each message value is JSON |
| `json.ignore-parse-errors` | `true` | Skip messages that are not valid JSON instead of failing the job |

All options below are from the Flink 1.20 documentation: [Kafka SQL connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/kafka/) and [JSON format](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/json/).

### All Kafka connector options

**Connection and topic**

| Option | Required | Default | Meaning |
|---|---|---|---|
| `connector` | yes | | Always `'kafka'` |
| `topic` | one of `topic` / `topic-pattern` | | Topic name; a source can read several, separated by `;` (e.g. `'topic-1;topic-2'`) |
| `topic-pattern` | | | A regular expression; the source reads every matching topic |
| `properties.bootstrap.servers` | yes | | Comma-separated list of Kafka brokers |
| `properties.group.id` | no (source only) | `KafkaSource-{table name}` | Consumer group ID |
| `properties.*` | no | | Any other Kafka client setting; see [below](#passing-kafka-client-settings-properties) |
| `scan.topic-partition-discovery.interval` | no | `5 minutes` | How often to look for new partitions (and new topics matching `topic-pattern`); `0` turns it off |

**Message format (key and value)**

| Option | Required | Default | Meaning |
|---|---|---|---|
| `format` / `value.format` | yes (one of them) | | Format of the message value: `json`, `csv`, `avro`, `raw`, … |
| `key.format` | no | | Format of the message key; if set, `key.fields` is required |
| `key.fields` | no | `[]` | Table columns that make up the key, separated by `;` |
| `key.fields-prefix` | no | | Prefix for key columns, to avoid name clashes with value columns; needs `value.fields-include = 'EXCEPT_KEY'` |
| `value.fields-include` | no | `ALL` | `ALL`: key columns are also in the value; `EXCEPT_KEY`: they are not |

[01-02](../02-key-ordering-and-dedup/README.md) reads the message key with `key.format`, `key.fields` and `value.fields-include`.

**Where to start reading**

| Option | Default | Meaning |
|---|---|---|
| `scan.startup.mode` | `group-offsets` | `earliest-offset`: from the first message. `latest-offset`: only new messages. `group-offsets`: from the offsets the consumer group last committed. `timestamp`: from a point in time. `specific-offsets`: from given offsets per partition. |
| `scan.startup.timestamp-millis` | | Start time (epoch milliseconds) for `timestamp` |
| `scan.startup.specific-offsets` | | Offsets for `specific-offsets`, e.g. `'partition:0,offset:42;partition:1,offset:300'` |

`scan.startup.mode` only applies when a job starts fresh. A job restored from a checkpoint or savepoint continues from the offsets saved in it; see [05 – Settings reference](../../05.%20Fault%20Tolerance%20%26%20Recovery/README.md#settings-reference).

**Where to stop reading (bounded source)**

By default a Kafka source never ends. With these options it stops at a given position, like a batch job:

| Option | Default | Meaning |
|---|---|---|
| `scan.bounded.mode` | `unbounded` | `latest-offset`, `group-offsets`, `timestamp` or `specific-offsets` |
| `scan.bounded.timestamp-millis` | | End time (epoch milliseconds) for `timestamp` |
| `scan.bounded.specific-offsets` | | End offsets per partition, same format as above |

**Writing to Kafka (sink only)**

| Option | Default | Meaning |
|---|---|---|
| `sink.partitioner` | `default` | How rows are spread over partitions: `default` (by key when the message has one), `fixed` (each Flink task writes to one partition), `round-robin`, or a custom class |
| `sink.delivery-guarantee` | `at-least-once` | `at-least-once`, `exactly-once` (uses Kafka transactions) or `none` |
| `sink.transactional-id-prefix` | | Required for `exactly-once`: prefix of the Kafka transaction IDs |
| `sink.parallelism` | same as the upstream operator | Parallelism of the sink |
| `sink.semantic` | | Deprecated; use `sink.delivery-guarantee` |

### Passing Kafka client settings: `properties.*`

Any Kafka consumer or producer setting can be passed by adding the prefix `properties.`; Flink removes the prefix and hands the setting to the Kafka client. For example:

```sql
'properties.allow.auto.create.topics' = 'false',
'properties.max.poll.records'         = '500',
```

Connecting to a secured Kafka cluster works the same way, with the normal Kafka client settings:

```sql
'properties.security.protocol' = 'SASL_SSL',
'properties.sasl.mechanism'    = '...',
'properties.sasl.jaas.config'  = '...',
'properties.ssl.truststore.location' = '...',
```

The documentation notes that Flink overrides some client settings itself (it names `auto.offset.reset` as an example): the start position comes from `scan.startup.mode`. One case where `properties.auto.offset.reset` is still used: with `scan.startup.mode = 'group-offsets'`, it decides where to start when the group has no committed offsets yet. [05-03](../../05.%20Fault%20Tolerance%20%26%20Recovery/03-savepoint-stop-resume/README.md) uses `'properties.auto.offset.reset' = 'earliest'` for this.

### JSON format options

| Option | Default | Meaning |
|---|---|---|
| `json.ignore-parse-errors` | `false` | `true`: skip rows that cannot be parsed, and set fields that cannot be parsed to NULL, instead of failing the job |
| `json.fail-on-missing-field` | `false` | `true`: fail when a field of the table is missing in the JSON. With `false` the column is NULL. |
| `json.timestamp-format.standard` | `'SQL'` | Timestamp format in the JSON, for reading and writing: `SQL` (`2026-11-25 09:00:00`) or `ISO-8601` (`2026-11-25T09:00:00`) |
| `json.map-null-key.mode` | `'FAIL'` | What to do with a NULL key in a `MAP` column: `FAIL`, `DROP` the entry, or `LITERAL` (replace it with `json.map-null-key.literal`) |
| `json.map-null-key.literal` | `'null'` | Replacement for NULL map keys when the mode is `LITERAL` |
| `json.encode.decimal-as-plain-number` | `false` | `true`: write decimals as plain numbers (`0.000000027`) instead of scientific notation (`2.7E-8`) |
| `json.encode.ignore-null-fields` | `false` | `true`: leave out NULL fields when writing JSON |
| `decode.json-parser.enabled` | `true` | Use the faster streaming JSON parser; set `false` to fall back to the older one if there are compatibility problems |

`json.ignore-parse-errors` makes a bad message disappear silently. To keep such messages for review, see the dead letter collection in [05-02](../../05.%20Fault%20Tolerance%20%26%20Recovery/02-restart-strategy/README.md).

### Kafka metadata columns

Besides the message content, a source table can read Kafka metadata into columns with `METADATA FROM '...'` (01-02 reads `partition` and `offset`):

| Key | Type | Meaning | Read / write |
|---|---|---|---|
| `topic` | `STRING NOT NULL` | Topic of the message | R/W |
| `partition` | `INT NOT NULL` | Partition | R |
| `offset` | `BIGINT NOT NULL` | Offset in the partition | R |
| `timestamp` | `TIMESTAMP_LTZ(3) NOT NULL` | Message timestamp | R/W |
| `timestamp-type` | `STRING NOT NULL` | `NoTimestampType`, `CreateTime` or `LogAppendTime` | R |
| `headers` | `MAP NOT NULL` | Message headers (values as raw bytes) | R/W |
| `leader-epoch` | `INT NULL` | Leader epoch, if available | R |

```sql
kafka_partition INT    METADATA FROM 'partition' VIRTUAL,
kafka_offset    BIGINT METADATA FROM 'offset'    VIRTUAL,
kafka_ts        TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
```

Read-only columns (R) must be marked `VIRTUAL` so that the table can also be used in `INSERT INTO`.

## What's next

Nothing in this job decides which message is newer: whatever Flink processes last overwrites MongoDB. [01-02 Key ordering and deduplication](../02-key-ordering-and-dedup/README.md) shows what goes wrong when messages arrive late or twice, and how to protect against it.
