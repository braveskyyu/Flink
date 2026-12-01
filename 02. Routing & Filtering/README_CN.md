<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 02. Routing & Filtering（路由与过滤）

[⬆ 返回首页](../README_CN.md)

用 Flink SQL 实现事件的路由与过滤：拆分、合并、区间关联、过滤、去重、窗口去重、模式匹配。7 个 case 都使用银行场景的数据。

```
测试数据 ─(kcat)─► Kafka topic ─► Flink SQL 作业 ─► MongoDB（数据库 rf）
```

环境版本：Flink 1.20.2、Kafka 4.0.0、MongoDB 8.0、flink-sql-connector-mongodb 2.0.0-1.20.0。

## 7 个 case

| # | 文件夹 | 学什么 | 银行场景 | 关键 SQL |
|---|---|---|---|---|
| 1 | [01-split-stream](01-split-stream/README_CN.md) | 一条流拆成多条 | 交易按渠道分到不同集合 | `EXECUTE STATEMENT SET` + 多个 `WHERE` |
| 2 | [02-merge-streams](02-merge-streams/README_CN.md) | 多条流合成一条 | 存款、定存、贷款三个系统的交易统一格式 | `UNION ALL` |
| 3 | [03-interval-join](03-interval-join/README_CN.md) | 两条流按时间区间关联 | 放款申请 30 分钟内是否得到确认 | `JOIN ... BETWEEN ... AND ... + INTERVAL` |
| 4 | [04-filter](04-filter/README_CN.md) | 过滤 | 挑出需要人工复核的大额交易 | `WHERE` / `IN` / `LIKE` / `COALESCE` |
| 5 | [05-deduplicate](05-deduplicate/README_CN.md) | 去掉重复事件 | 同一笔支付被重复发送 | `ROW_NUMBER() ... WHERE rn = 1` |
| 6 | [06-deduplicate-per-window](06-deduplicate-per-window/README_CN.md) | 每个时间窗口内去重 | 低余额提醒每小时最多一次 | `TUMBLE` + `ROW_NUMBER` |
| 7 | [07-match-recognize](07-match-recognize/README_CN.md) | 在事件流里找模式 | 盗刷测试：小额试探后紧跟大额 | `MATCH_RECOGNIZE` |

**建议顺序**：4 → 1 → 2 → 5 → 3 → 6 → 7。
4、1、2 最简单，不涉及时间；从 5 开始会用到“时间属性”和 watermark，难度逐步上升。

## 运行环境

这些 case 运行在本地 Docker 环境里，下面这些容器在同一个 Docker 网络中：

| 容器 | 用途 |
|---|---|
| `broker` | Kafka broker（`broker:9092`） |
| `kcat` | 发送、读取 Kafka 消息的命令行工具 |
| `jobmanager`、`taskmanager`、`sql-client` | Flink 1.20 集群和 SQL client（镜像里已带 Kafka 和 MongoDB 的 SQL connector） |
| `mongo` | MongoDB 8.0（`mongo:27017`，映射到本机 `localhost:27017`） |
| `kafka-ui`（可选） | Kafka 网页界面，<http://localhost:8080> |

安装和启动这个环境，见示例首页的[安装](../README_CN.md#安装)一节。下面所有命令都在 **Windows PowerShell**（不是 cmd）里执行，位置是 **examples 目录**（包含 `docker-compose.yml` 的那个目录）。

Kafka 和 MongoDB 的 SQL connector 已打包进 Flink 镜像，作业不需要额外加载 jar。

## 输出都在 MongoDB 的 `rf` 数据库里

| case | 集合 | 主键（= 文档的 `_id`） |
|---|---|---|
| 01 | `rf01_txn_atm` / `rf01_txn_online` / `rf01_txn_other` | `txn_id` |
| 02 | `rf02_txn_unified` | `(source_system, account_no, event_time)` |
| 03 | `rf03_disb_matched` | `request_id` |
| 04 | `rf04_txn_review` | `txn_id` |
| 05 | `rf05_payment_dedup` | `txn_id` |
| 06 | `rf06_low_balance_notify` | `(acct_no, window_start)` |
| 07 | `rf07_card_testing_alert` | `(card_no, large_txn_id)` |

- 每个 sink 都定义了主键，所以是 **upsert**：同一个主键只会有一条文档，重复处理也不会多出重复数据。
- 主键只有一个字段时，`_id` 就是这个字段的值；有多个字段时，`_id` 是一个嵌套文档，例如 `_id: { acct_no: 'A1001', window_start: ... }`。
- 可以在 **MongoDB Compass** 里看：连接 `mongodb://localhost:27017` → `rf` 数据库。记得在 Documents 页点刷新按钮或 **Find**。
- `TIMESTAMP(3)` 类型的列在 MongoDB 里显示成 `ISODate('...Z')`。数值不变（10:04 还是 10:04），只是这个类型不带时区，被当作 UTC 存储。

## 每个 case 都是同样的 4 步

每个 case 的 README 里都有完整命令，这里先说明它们分别在做什么。

**① 发测试数据到 Kafka**：kcat 从 `/examples`（examples 目录挂载在这里）读取数据文件并逐行发送。

```powershell
docker exec kcat kcat -b broker:9092 -t rf04.txn -P -l "/examples/02. Routing & Filtering/04-filter/data/txn.txt"
```

**② 提交 Flink SQL 作业**：启动一个临时的 SQL client 容器，执行 `/examples` 下某个 case 的 `job.sql`。

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/02. Routing & Filtering/04-filter/job.sql"
```

**③ 看结果**：在 Compass 里看，或者用 mongosh 查：

```powershell
'db.getSiblingDB("rf").rf04_txn_review.find().forEach(x => printjson(x))' | docker exec -i mongo mongosh --quiet
```

输入数据也可以在 Kafka UI（<http://localhost:8080>）里看。

**④ 停止作业**：在 Flink UI（<http://localhost:8081>）里点进作业，再点 **Cancel Job**。

> ⚠️ **一定要停掉不用的作业。** 本机 Flink 只有 **3 个 slot**，每个作业占 1 个，同时最多跑 3 个。slot 满了以后，新作业会一直卡在 CREATED / SCHEDULED 状态。

## 用到“事件时间”的 case（3、5、6、7）要先建 1 个分区的 topic

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic rf06.low-balance --partitions 1
```

原因：Kafka 自动创建的 topic 有 3 个分区。测试数据很少时，有的分区可能一条消息都没有。Flink 的 watermark（事件时间进度）取的是**所有分区里最慢的那个**，空分区会让 watermark 一直不前进，窗口、模式匹配就永远不会输出。

生产环境一般不这样做，而是配置空闲超时，例如 `SET 'table.exec.source.idle-timeout' = '10s';`，让长时间没数据的分区不再拖住 watermark。这里为了让例子简单、结果稳定，直接用 1 个分区。

## 重新跑一遍（清空数据）

作业是从 topic 最早的消息开始读的（`earliest-offset`）。想从头再来，先停掉作业，再删除这个 case 的 topic 和集合（把 `rf04` 换成对应的 case 编号）：

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | Select-String '^rf04\.' | ForEach-Object { docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $_.Line --if-exists }
```

```powershell
'db.getSiblingDB("rf").getCollectionNames().filter(n => n.startsWith("rf04")).forEach(n => db.getSiblingDB("rf")[n].drop())' | docker exec -i mongo mongosh --quiet
```

## 输出写 MongoDB 还是写 Kafka？

这一组统一写 MongoDB，方便在 Compass 里按 `_id` 直接查看结果。真实项目里两种写法都常见：

| | 写 Kafka topic | 写 MongoDB |
|---|---|---|
| 存的是 | “发生了什么”（事件，保留每一条和先后顺序） | “现在是什么”（按主键覆盖后的状态） |
| 谁来用 | 多个下游各自订阅，可以继续交给下一个 Flink 作业 | 应用按 key 查询，比如手机银行 App 查某个账户 |
| 能否重放 | 能，可以从某个 offset 重新读 | 不能，只有最新值 |

常见的做法是：MongoDB 这类运营数据库作为主链路的终点；拆分、过滤后的中间结果如果要给其它系统用，就写回 Kafka。
