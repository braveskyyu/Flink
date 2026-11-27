<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 04-02 Handle timestamps：时间处理

[⬆ 返回首页](../../README_CN.md) | [04. Manipulating & Enriching](../README_CN.md)

**场景**：不同源系统发来的时间格式不一样。每条测试消息都用两种格式表示同一个时刻：

| 字段 | 格式 | 例子 |
|---|---|---|
| `epoch_ms` | 从 1970-01-01 UTC 起的毫秒数 | `1795656615000` |
| `as400_date` + `as400_time` | AS400 风格的 `CYYMMDD` + `HHMMSS` 字符串（C 是世纪：0 = 19xx，1 = 20xx） | `"1261126"` + `"93015"` |

两者都表示新加坡时间 2026 年 11 月 26 日 09:30:15。作业把它们转换成正规的时间类型，并派生出几个常用字段。

```
me02.txn ─► 转换 + 派生 ─► me.me02_txn_times（MongoDB，主键 txn_id）
```

参考教程：[Handle timestamps](https://developer.confluent.io/confluent-tutorials/timestamp-handling/flinksql/)

## 文件说明

| 文件 | 作用 |
|---|---|
| [job.sql](job.sql) | Flink SQL 作业 |
| [data/txn.txt](data/txn.txt) | 测试消息，发送到 Kafka topic `me02.txn` |

## 关键 SQL（完整见 [job.sql](job.sql)）

**用计算列在读取时转换：**

```sql
ts_epoch AS TO_TIMESTAMP_LTZ(epoch_ms, 3),
ts_as400 AS TO_TIMESTAMP(
              CONCAT(CAST(1900 + CAST(SUBSTRING(as400_date, 1, 3) AS INT) AS STRING),  -- "126" -> 2026
                     SUBSTRING(as400_date, 4, 4),                                      -- "1126"
                     LPAD(as400_time, 6, '0')),                                        -- "93015" -> "093015"
              'yyyyMMddHHmmss'),
WATERMARK FOR ts_epoch AS ts_epoch - INTERVAL '5' SECOND
```

| 函数 | 作用 | 注意 |
|---|---|---|
| `TO_TIMESTAMP_LTZ(epoch, 3)` | epoch → `TIMESTAMP_LTZ`（一个绝对的时刻） | 第二个参数是单位：`3` = 毫秒，`0` = 秒。单位写错会得到 1970 年或很遥远的未来 |
| `TO_TIMESTAMP(string, format)` | 字符串 → `TIMESTAMP`（本地日期时间，不带时区） | 格式必须和字符串完全对应 |
| `DATE_FORMAT(ts, format)` | 时间 → 字符串 | |
| `CONVERT_TZ(string, 原时区, 目标时区)` | 把 `yyyy-MM-dd HH:mm:ss` 字符串从一个时区换算到另一个时区 | 参数是字符串，不是时间类型 |
| `HOUR(ts)`、`DAYOFWEEK(ts)` | 取时间的某一部分 | `DAYOFWEEK`：1 = 星期日 … 7 = 星期六 |

`BIGINT` 不能定义 watermark，但计算出来的时间列可以，所以 `WATERMARK FOR ts_epoch` 定义在计算列上。

**两种时间类型：**

- `TIMESTAMP_LTZ` 是一个绝对时刻，显示和换算时使用会话时区，这里用 `SET 'table.local-time-zone' = 'Asia/Singapore'` 设置。
- `TIMESTAMP` 是不带时区的本地时间：只有“09:30:15”，不说明是哪里的 09:30:15。
- `CAST(ts_epoch AS TIMESTAMP(3))` 把这个时刻转换成新加坡本地时间，`same_moment` 用它来检查两个来源是否一致。

## 运行（PowerShell，在 examples 目录执行）

**1. 发测试数据**

```powershell
docker exec kcat kcat -b broker:9092 -t me02.txn -P -l "/examples/04. Manipulating & Enriching/02-handle-timestamps/data/txn.txt"
```

**2. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Manipulating & Enriching/02-handle-timestamps/job.sql"
```

**3. 看结果**

```powershell
'db.getSiblingDB("me").me02_txn_times.find().sort({_id:1}).forEach(x => print(x._id+"  sg_time="+x.sg_time+"  utc_time="+x.utc_time+"  date="+x.business_date+"  hour="+x.hour_of_day+"  day_of_week="+x.day_of_week+"  same_moment="+x.same_moment))' | docker exec -i mongo mongosh --quiet
```

```powershell
'printjson(db.getSiblingDB("me").me02_txn_times.findOne({_id:"P1"}))' | docker exec -i mongo mongosh --quiet
```

**4. 停止作业**：Flink UI → `me02-handle-timestamps` → Cancel Job

## 运行结果

```
P1  sg_time=2026-11-26 09:30:15  utc_time=2026-11-26 01:30:15  date=2026-11-26  hour=9  day_of_week=5  same_moment=true
P2  sg_time=2026-11-26 23:59:59  utc_time=2026-11-26 15:59:59  date=2026-11-26  hour=23  day_of_week=5  same_moment=true
P3  sg_time=2026-11-30 10:05:00  utc_time=2026-11-30 02:05:00  date=2026-11-30  hour=10  day_of_week=2  same_moment=true
```

- 三条的 `same_moment` 都是 true：epoch 和 AS400 字段表示的是同一个时刻。
- `day_of_week`：2026 年 11 月 26 日是星期四（5），11 月 30 日是星期一（2）。

P1 的完整文档：

```
{
  _id: 'P1',
  business_date: '2026-11-26',
  day_of_week: Long('5'),
  epoch_ms: Long('1795656615000'),
  hour_of_day: Long('9'),
  same_moment: true,
  sg_time: '2026-11-26 09:30:15',
  ts_as400: ISODate('2026-11-26T09:30:15.000Z'),
  ts_epoch: ISODate('2026-11-26T01:30:15.000Z'),
  txn_id: 'P1',
  utc_time: '2026-11-26 01:30:15'
}
```

注意两种类型在 MongoDB 里的存法不同：

- `ts_epoch`（`TIMESTAMP_LTZ`）存的是真实时刻：UTC 01:30:15，也就是新加坡 09:30:15。
- `ts_as400`（`TIMESTAMP`，不带时区）把本地时间的数值当作 UTC 存：09:30:15Z。

需要跨时区比较时，用 `TIMESTAMP_LTZ`。

## 自己试试

- 把 `TO_TIMESTAMP_LTZ(epoch_ms, 3)` 改成 `TO_TIMESTAMP_LTZ(epoch_ms, 0)`，看看会得到什么日期。
- 把 `table.local-time-zone` 改成 `'UTC'`，对比 `same_moment` 的变化。
