<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 04-04 Handle maps：Map 处理

[⬆ 返回首页](../../README_CN.md) | [04. Manipulating & Enriching](../README_CN.md)

**场景**：刷卡交易带一个自由格式的 `attrs` 对象，里面有哪些 key 取决于渠道：ATM 交易有终端号和城市，网上交易有商户和 IP 所在国家，等等。下游只需要其中几个，作为普通字段。

```
me04.txn（attrs = {...}）─► 读取属性 ─► me.me04_txn_flat（MongoDB，主键 txn_id）
```

参考教程：[Handle maps](https://developer.confluent.io/confluent-tutorials/map-datatype/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/txn.txt](data/txn.txt) | 测试消息，发送到 Kafka topic `me04.txn` |

## 关键 SQL（完整见 [job.sql](job.sql)）

key 不固定的 JSON 对象，定义成 map：

```sql
attrs  MAP<STRING, STRING>
```

使用方式：

```sql
attrs['channel']                                      AS channel,
attrs['terminal_id']                                  AS terminal_id,
COALESCE(attrs['city'], 'UNKNOWN')                    AS city,
CARDINALITY(attrs)                                    AS attr_count,
MAP_KEYS(attrs)                                       AS attr_keys,
MAP['system', 'CARDS', 'channel', attrs['channel']]   AS source_info
```

| 表达式 | 作用 |
|---|---|
| `attrs['key']` | 取某个 key 的值；key 不存在时返回 **NULL** |
| `COALESCE(attrs['city'], 'UNKNOWN')` | key 不存在时给一个默认值 |
| `CARDINALITY(attrs)` | 一共有几个键值对 |
| `MAP_KEYS(attrs)` / `MAP_VALUES(attrs)` | 所有 key / 所有值，返回数组 |
| `MAP['k1', v1, 'k2', v2]` | 构造一个新的 map |

map 适合 key 会变化的属性。如果 key 是固定、已知的，用 `ROW<...>` 类型更好，因为每个字段可以有自己的类型。

## 运行（PowerShell，在 examples 目录执行）

**1. 发测试数据**

```powershell
docker exec kcat kcat -b broker:9092 -t me04.txn -P -l "/examples/04. Manipulating & Enriching/04-handle-maps/data/txn.txt"
```

**2. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Manipulating & Enriching/04-handle-maps/job.sql"
```

**3. 看结果**

```powershell
'db.getSiblingDB("me").me04_txn_flat.find().sort({_id:1}).forEach(x => print(x._id+"  channel="+x.channel+"  terminal="+x.terminal_id+"  city="+x.city+"  attr_count="+x.attr_count+"  keys="+JSON.stringify(x.attr_keys)+"  source_info="+JSON.stringify(x.source_info)))' | docker exec -i mongo mongosh --quiet
```

**4. 停止作业**：Flink UI → `me04-handle-maps` → Cancel Job

## 运行结果

```
M1  channel=ATM  terminal=ATM-0101  city=Singapore  attr_count=3  keys=["city","channel","terminal_id"]  source_info={"system":"CARDS","channel":"ATM"}
M2  channel=ONLINE  terminal=null  city=UNKNOWN  attr_count=3  keys=["ip_country","merchant","channel"]  source_info={"system":"CARDS","channel":"ONLINE"}
M3  channel=POS  terminal=POS-7788  city=Kuala Lumpur  attr_count=4  keys=["city","mcc","channel","terminal_id"]  source_info={"system":"CARDS","channel":"POS"}
M4  channel=ATM  terminal=ATM-0202  city=UNKNOWN  attr_count=2  keys=["channel","terminal_id"]  source_info={"system":"CARDS","channel":"ATM"}
```

- M2 没有 `terminal_id`，所以是 `null`；M2 和 M4 没有 `city`，所以用了默认值 `UNKNOWN`。
- `attr_keys` 里 key 的顺序不固定：map 本身没有顺序。

## 自己试试

- 只保留有终端号的交易：加上 `WHERE attrs['terminal_id'] IS NOT NULL`。
- 再加一列 `MAP_VALUES(attrs)`，类型是 `ARRAY<STRING>`。
