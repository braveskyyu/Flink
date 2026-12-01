<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 01. Kafka to MongoDB

[⬆ 返回首页](../README_CN.md)

其他所有例子的起点：先用一个 Flink SQL 作业从 Kafka 读 JSON 消息、upsert 写入 MongoDB；再看消息迟到或重复时会出什么问题，以及怎么防范；最后看怎么把 CDC 工具捕获的数据库变更（新增、修改、删除）应用到 MongoDB。

```
测试数据 ─(kcat)─► Kafka topic ─► Flink SQL 作业 ─► MongoDB（数据库 bank）
```

## 3 个 case

| # | 文件夹 | 主题 | 学什么 |
|---|---|---|---|
| 1 | [01-basic-pipeline](01-basic-pipeline/README_CN.md) | 最基本的链路 | Kafka source 表、MongoDB sink 表、`INSERT INTO … SELECT`、按主键 upsert |
| 2 | [02-key-ordering-and-dedup](02-key-ordering-and-dedup/README_CN.md) | 顺序与去重 | 消息 key 与分区、按 key 保证顺序、用 `ROW_NUMBER() … WHERE rn = 1` 只保留最新版本 |
| 3 | [03-cdc-debezium-json](03-cdc-debezium-json/README_CN.md) | CDC | 用 `debezium-json` 把 Debezium 的变更事件（新增、修改、删除）应用到 MongoDB；在 changelog 上做聚合 |

**建议顺序**：1 → 2 → 3。

## 开始之前

环境需要已经启动，见首页的[安装](../README_CN.md#安装)。所有命令都在 **Windows PowerShell**（不是 cmd）里执行，位置是 **examples 文件夹**（包含 `docker-compose.yml` 的目录）。

## 输出：MongoDB 数据库 `bank`

| Case | Topic | 集合 | 主键（= 文档 `_id`） |
|---|---|---|---|
| 01 | `loan-account` | `loan_account` | `acct_no` |
| 02 | `loan-account-v2` | `loan_account_naive`、`loan_account_v2` | `acct_no` |
| 03 | `lnsdb.LNS.LOAN_ACCOUNT` | `loan_account_cdc`、`loan_type_summary_cdc` | `acct_no` / `loan_type` |

可以用 **MongoDB Compass** 查看结果：连接 `mongodb://localhost:27017` → 数据库 `bank`。

## 重新运行一个 case（清空数据）

作业从最早的 offset（`earliest-offset`）读 topic。要重新开始，先停掉作业，再删掉这个 case 的 topic 和集合。Case 01：

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic loan-account --if-exists
```

```powershell
'db.getSiblingDB("bank").loan_account.drop()' | docker exec -i mongo mongosh --quiet
```

Case 02：

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic loan-account-v2 --if-exists
```

```powershell
'["loan_account_naive","loan_account_v2"].forEach(n => db.getSiblingDB("bank")[n].drop())' | docker exec -i mongo mongosh --quiet
```

Case 03：

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic lnsdb.LNS.LOAN_ACCOUNT --if-exists
```

```powershell
'["loan_account_cdc","loan_type_summary_cdc"].forEach(n => db.getSiblingDB("bank")[n].drop())' | docker exec -i mongo mongosh --quiet
```
