<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 04-02 Handle timestamps

[⬆ Examples home](../../README.md) | [04. Manipulating & Enriching](../README.md)

**Scenario**: source systems send times in different formats. Each test message carries the same moment twice:

| Field | Format | Example |
|---|---|---|
| `epoch_ms` | Milliseconds since 1970-01-01 UTC | `1795656615000` |
| `as400_date` + `as400_time` | AS400-style `CYYMMDD` + `HHMMSS` strings (C = century: 0 = 19xx, 1 = 20xx) | `"1261126"` + `"93015"` |

Both mean 26 Nov 2026, 09:30:15 Singapore time. The job converts them into proper timestamps and derives a few useful fields.

```
me02.txn ─► convert + derive ─► me.me02_txn_times (MongoDB, primary key txn_id)
```

Reference: [Handle timestamps](https://developer.confluent.io/confluent-tutorials/timestamp-handling/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/txn.txt](data/txn.txt) | Test messages, sent to Kafka topic `me02.txn` |

## Key SQL (full version in [job.sql](job.sql))

**Computed columns convert while reading:**

```sql
ts_epoch AS TO_TIMESTAMP_LTZ(epoch_ms, 3),
ts_as400 AS TO_TIMESTAMP(
              CONCAT(CAST(1900 + CAST(SUBSTRING(as400_date, 1, 3) AS INT) AS STRING),  -- "126" -> 2026
                     SUBSTRING(as400_date, 4, 4),                                      -- "1126"
                     LPAD(as400_time, 6, '0')),                                        -- "93015" -> "093015"
              'yyyyMMddHHmmss'),
WATERMARK FOR ts_epoch AS ts_epoch - INTERVAL '5' SECOND
```

| Function | Does | Watch out for |
|---|---|---|
| `TO_TIMESTAMP_LTZ(epoch, 3)` | Epoch → `TIMESTAMP_LTZ` (an absolute instant) | The second argument is the unit: `3` = milliseconds, `0` = seconds. A wrong unit gives a date in 1970 or far in the future |
| `TO_TIMESTAMP(string, format)` | String → `TIMESTAMP` (a local date-time, no time zone) | The format must match the string exactly |
| `DATE_FORMAT(ts, format)` | Timestamp → string | |
| `CONVERT_TZ(string, from_tz, to_tz)` | Shifts a `yyyy-MM-dd HH:mm:ss` string between time zones | Works on strings, not timestamps |
| `HOUR(ts)`, `DAYOFWEEK(ts)` | Parts of a timestamp | `DAYOFWEEK`: 1 = Sunday … 7 = Saturday |

A `BIGINT` cannot carry a watermark, but a computed timestamp column can, which is why `WATERMARK FOR ts_epoch` is declared on the computed column.

**Two timestamp types:**

- `TIMESTAMP_LTZ` is an absolute instant. It is displayed and converted in the session time zone, set here with `SET 'table.local-time-zone' = 'Asia/Singapore'`.
- `TIMESTAMP` is a local date-time with no time zone: "09:30:15" without saying where.
- `CAST(ts_epoch AS TIMESTAMP(3))` converts the instant to Singapore local time, so `same_moment` checks that both sources agree.

## Run (PowerShell, from the examples folder)

**1. Send the sample data**

```powershell
docker exec kcat kcat -b broker:9092 -t me02.txn -P -l "/examples/04. Manipulating & Enriching/02-handle-timestamps/data/txn.txt"
```

**2. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Manipulating & Enriching/02-handle-timestamps/job.sql"
```

**3. Check the result**

```powershell
'db.getSiblingDB("me").me02_txn_times.find().sort({_id:1}).forEach(x => print(x._id+"  sg_time="+x.sg_time+"  utc_time="+x.utc_time+"  date="+x.business_date+"  hour="+x.hour_of_day+"  day_of_week="+x.day_of_week+"  same_moment="+x.same_moment))' | docker exec -i mongo mongosh --quiet
```

```powershell
'printjson(db.getSiblingDB("me").me02_txn_times.findOne({_id:"P1"}))' | docker exec -i mongo mongosh --quiet
```

**4. Stop the job**: Flink UI → `me02-handle-timestamps` → Cancel Job

## Result

```
P1  sg_time=2026-11-26 09:30:15  utc_time=2026-11-26 01:30:15  date=2026-11-26  hour=9  day_of_week=5  same_moment=true
P2  sg_time=2026-11-26 23:59:59  utc_time=2026-11-26 15:59:59  date=2026-11-26  hour=23  day_of_week=5  same_moment=true
P3  sg_time=2026-11-30 10:05:00  utc_time=2026-11-30 02:05:00  date=2026-11-30  hour=10  day_of_week=2  same_moment=true
```

- `same_moment=true` for all three: the epoch and the AS400 fields describe the same moments.
- `day_of_week`: 26 Nov 2026 is a Thursday (5), 30 Nov 2026 a Monday (2).

The full P1 document:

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

Note how the two types are stored in MongoDB:

- `ts_epoch` (`TIMESTAMP_LTZ`) is stored as the real instant: 01:30:15 UTC = 09:30:15 in Singapore.
- `ts_as400` (`TIMESTAMP`, no time zone) is stored with its local value as if it were UTC: 09:30:15Z.

Use `TIMESTAMP_LTZ` when the data must be compared across time zones.

## Try it yourself

- Change `TO_TIMESTAMP_LTZ(epoch_ms, 3)` to `TO_TIMESTAMP_LTZ(epoch_ms, 0)` and see what date you get.
- Change `table.local-time-zone` to `'UTC'` and compare `same_moment`.
