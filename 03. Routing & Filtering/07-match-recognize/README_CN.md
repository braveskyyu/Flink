<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 03-07 MATCH_RECOGNIZE：在事件流里找模式

[⬆ 返回首页](../../README_CN.md) | [03. Routing & Filtering](../README_CN.md)

**场景**：盗刷测试（card testing）。盗刷者拿到卡号后，会先刷一笔很小的金额，试探这张卡能不能用；成功后紧接着刷一笔大额。要识别的模式是：

> 同一张卡，**一笔 < 5 元的交易，紧接着下一笔就是 > 1000 元的交易**，而且两笔在 **10 分钟内**。

```
rf07.card-txn (Kafka) ─► MATCH_RECOGNIZE（按卡找“小额 → 大额”）─► rf.rf07_card_testing_alert (MongoDB，主键 card_no + large_txn_id)
```

参考教程：[Pattern match with MATCH_RECOGNIZE](https://developer.confluent.io/confluent-tutorials/pattern-matching/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/card-txn.txt](data/card-txn.txt) | 测试消息，发送到 Kafka topic `rf07.card-txn` |

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
SELECT *
FROM card_txn
MATCH_RECOGNIZE (
  PARTITION BY card_no                 -- ① 每张卡单独找
  ORDER BY event_time                  -- ② 按事件时间排序
  MEASURES                             -- ⑤ 命中后输出什么
    S.txn_id AS small_txn_id, S.amount AS small_amount, S.event_time AS small_time,
    L.txn_id AS large_txn_id, L.amount AS large_amount, L.event_time AS large_time
  ONE ROW PER MATCH                    -- ⑥ 每次命中输出一行
  AFTER MATCH SKIP PAST LAST ROW       -- ⑦ 命中后从哪里继续找
  PATTERN (S L) WITHIN INTERVAL '10' MINUTE   -- ③ 模式：S 后面紧跟 L，10 分钟内
  DEFINE                               -- ④ S、L 分别是什么样的交易
    S AS S.amount < 5,
    L AS L.amount > 1000
);
```

（上面的行尾注释只是为了讲解。[job.sql](job.sql) 里的注释都写在语句之外，因为 SQL client 不接受写在语句内部的注释。）

**建议按 ① → ④ 的顺序读**，比按书写顺序更好理解：

| 步骤 | 子句 | 意思 |
|---|---|---|
| ① | `PARTITION BY card_no` | 每张卡是一条独立的序列 |
| ② | `ORDER BY event_time` | 序列按事件时间排好（必须是时间属性，升序） |
| ③ | `PATTERN (S L)` | 要找的形状：一个 S 紧接一个 L。和正则表达式很像，`S+` 表示一个或多个 S，`S{3}` 表示正好 3 个 S |
| ③ | `WITHIN INTERVAL '10' MINUTE` | 整个模式必须在 10 分钟内完成 |
| ④ | `DEFINE` | 给 S、L 下定义：S 是金额 < 5 的交易，L 是金额 > 1000 的交易 |
| ⑤ | `MEASURES` | 命中后要输出的字段，`S.txn_id` 表示 S 那一条交易的 txn_id |
| ⑥ | `ONE ROW PER MATCH` | 每次命中输出一行（Flink 只支持这一种） |
| ⑦ | `AFTER MATCH SKIP PAST LAST ROW` | 命中后，从这次命中的最后一条之后继续找，同一笔交易不会被用在两次命中里 |

**`PATTERN (S L)` 是“紧接着”**：S 和 L 中间不能夹别的交易，否则就不算命中。

## 运行（PowerShell）

**1. 先建 1 个分区的输入 topic**（模式匹配要等 watermark，原因见[顶层 README](../README_CN.md)）

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic rf07.card-txn --partitions 1
```

**2. 发测试数据**

```powershell
docker exec kcat kcat -b broker:9092 -t rf07.card-txn -P -l "/examples/03. Routing & Filtering/07-match-recognize/data/card-txn.txt"
```

测试数据设计：

| 卡 | 交易序列 | 预期 | 原因 |
|---|---|---|---|
| CARD-A | 1.00（10:00）→ 2500（10:03） | ✅ 命中 | 小额紧跟大额，相隔 3 分钟 |
| CARD-B | 1.00（10:01）→ 2000（10:31） | ❌ | 相隔 30 分钟，超过 10 分钟 |
| CARD-C | 50（10:04）→ 3000（10:06） | ❌ | 50 不算小额（不 < 5） |
| CARD-D | 2.00 → 20 → 1500（10:05 ~ 10:08） | ❌ | 小额和大额中间夹了一笔 20，不是“紧接着” |
| CARD-E | 30（11:00） | — | 正常交易，也是文件里的最后一条。它把 watermark 推到 10:59:55，让前面所有交易（包括 CARD-B 在 10:31 的那笔）都被处理 |

**3. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Routing & Filtering/07-match-recognize/job.sql"
```

**4. 看结果**

```powershell
'db.getSiblingDB("rf").rf07_card_testing_alert.find().forEach(x => printjson(x))' | docker exec -i mongo mongosh --quiet
```

**5. 停止作业**：Flink UI → `rf07-match-recognize` → Cancel Job

## 运行结果

```
{
  _id: { card_no: 'CARD-A', large_txn_id: 'K003' },
  card_no: 'CARD-A',
  large_amount: Decimal128('2500.00'),
  large_time: ISODate('2026-11-26T10:03:00.000Z'),
  large_txn_id: 'K003',
  small_amount: Decimal128('1.00'),
  small_time: ISODate('2026-11-26T10:00:00.000Z'),
  small_txn_id: 'K001'
}
```

主键 `(card_no, large_txn_id)`：同一张卡可能多次命中，每次命中的大额交易不同，所以用“卡号 + 大额交易号”唯一标识一次告警。

只有 CARD-A 命中，和预期一致。

## 最后一条数据（CARD-E）的作用

`MATCH_RECOGNIZE` 匹配之前要先把每张卡的交易**按事件时间排好序**，所以一笔交易要等 watermark 追上它的时间才会被处理（watermark = 目前见过的最大事件时间 − 5 秒）。因此，文件里的最后一条数据自己永远不会被处理，它的作用只是把 watermark 往前推，让它前面的数据被处理。

- CARD-E（11:00）是最后一条时，watermark 最终到 **10:59:55**，其它所有交易都会被处理。
- 去掉 CARD-E 后，最后一条变成 CARD-B 在 10:31 的交易，watermark 最终到 **10:30:55**。CARD-A 的匹配（10:00 和 10:03）**照样会输出**，因为两笔都早于 10:30:55。只有 10:31 那笔没被处理，但它本来就凑不成匹配，所以结果不受影响。

实际生产环境里数据源源不断，watermark 会一直往前走。

## 自己试试

- 把 CARD-D 的模式改成允许中间夹交易：`PATTERN (S M* L)`，然后在 DEFINE 里加上 `M AS M.amount <= 1000`。重新跑一次，CARD-D 应该也会命中。
- 把 `WITHIN INTERVAL '10' MINUTE` 改成 `'1' HOUR`，CARD-B 会不会命中？
- 去掉 `card-txn.txt` 里最后一行 CARD-E，重新跑（先清空数据）。CARD-A 照样会命中，原因见上一节。然后在 Kafka UI 里发 `{"txn_id":"K011","card_no":"CARD-F","amount":1.00,"merchant":"SHOP","event_time":"2026-11-26 12:00:00"}` 和 `{"txn_id":"K012","card_no":"CARD-F","amount":5000.00,"merchant":"SHOP","event_time":"2026-11-26 12:02:00"}`：这次匹配要等再来一条时间更晚的数据之后才会输出。
