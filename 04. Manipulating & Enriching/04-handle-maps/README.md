<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 04-04 Handle maps

[⬆ Examples home](../../README.md) | [04. Manipulating & Enriching](../README.md)

**Scenario**: card transactions carry a free-form `attrs` object whose keys depend on the channel: ATM transactions have a terminal and city, online ones a merchant and IP country, and so on. Downstream wants a few of these as regular fields.

```
me04.txn (attrs = {...}) ─► read attributes ─► me.me04_txn_flat (MongoDB, primary key txn_id)
```

Reference: [Handle maps](https://developer.confluent.io/confluent-tutorials/map-datatype/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/txn.txt](data/txn.txt) | Test messages, sent to Kafka topic `me04.txn` |

## Key SQL (full version in [job.sql](job.sql))

A JSON object with arbitrary keys is declared as a map:

```sql
attrs  MAP<STRING, STRING>
```

and used like this:

```sql
attrs['channel']                                      AS channel,
attrs['terminal_id']                                  AS terminal_id,
COALESCE(attrs['city'], 'UNKNOWN')                    AS city,
CARDINALITY(attrs)                                    AS attr_count,
MAP_KEYS(attrs)                                       AS attr_keys,
MAP['system', 'CARDS', 'channel', attrs['channel']]   AS source_info
```

| Expression | Does |
|---|---|
| `attrs['key']` | Value for a key; **NULL** if the key is missing |
| `COALESCE(attrs['city'], 'UNKNOWN')` | Default value for a missing key |
| `CARDINALITY(attrs)` | Number of entries |
| `MAP_KEYS(attrs)` / `MAP_VALUES(attrs)` | Keys / values as an array |
| `MAP['k1', v1, 'k2', v2]` | Builds a new map |

A map suits attributes whose keys vary. When the keys are fixed and known, a `ROW<...>` type is the better choice, because each field then has its own type.

## Run (PowerShell, from the examples folder)

**1. Send the sample data**

```powershell
docker exec kcat kcat -b broker:9092 -t me04.txn -P -l "/examples/04. Manipulating & Enriching/04-handle-maps/data/txn.txt"
```

**2. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Manipulating & Enriching/04-handle-maps/job.sql"
```

**3. Check the result**

```powershell
'db.getSiblingDB("me").me04_txn_flat.find().sort({_id:1}).forEach(x => print(x._id+"  channel="+x.channel+"  terminal="+x.terminal_id+"  city="+x.city+"  attr_count="+x.attr_count+"  keys="+JSON.stringify(x.attr_keys)+"  source_info="+JSON.stringify(x.source_info)))' | docker exec -i mongo mongosh --quiet
```

**4. Stop the job**: Flink UI → `me04-handle-maps` → Cancel Job

## Result

```
M1  channel=ATM  terminal=ATM-0101  city=Singapore  attr_count=3  keys=["city","channel","terminal_id"]  source_info={"system":"CARDS","channel":"ATM"}
M2  channel=ONLINE  terminal=null  city=UNKNOWN  attr_count=3  keys=["ip_country","merchant","channel"]  source_info={"system":"CARDS","channel":"ONLINE"}
M3  channel=POS  terminal=POS-7788  city=Kuala Lumpur  attr_count=4  keys=["city","mcc","channel","terminal_id"]  source_info={"system":"CARDS","channel":"POS"}
M4  channel=ATM  terminal=ATM-0202  city=UNKNOWN  attr_count=2  keys=["channel","terminal_id"]  source_info={"system":"CARDS","channel":"ATM"}
```

- M2 has no `terminal_id`, so it is `null`; M2 and M4 have no `city`, so the default `UNKNOWN` is used.
- The order of keys in `attr_keys` is not guaranteed: a map has no order.

## Try it yourself

- Keep only transactions that have a terminal: add `WHERE attrs['terminal_id'] IS NOT NULL`.
- Add `MAP_VALUES(attrs)` as another `ARRAY<STRING>` column.
