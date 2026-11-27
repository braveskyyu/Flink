<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 03-03 Interval Join: join two streams within a time range

[⬆ Examples home](../../README.md) | [03. Routing & Filtering](../README.md)

**Scenario**: a loan disbursement happens in two steps: a **disbursement request** is submitted, and after back-office processing a **disbursement confirmation** is sent. The two messages are on two topics. We want the disbursements confirmed **within 30 minutes** of the request, and how many minutes it took.

```
rf03.disb-request (request_id, loan_no, amount, request_time) ──┐
                                                                ├─► interval join ─► rf.rf03_disb_matched (MongoDB)
rf03.disb-confirm (confirm_id, request_id, status, confirm_time)┘    same request_id, and
                                                                     confirm_time within [request_time, request_time + 30 min]
```

Reference: [Interval joins](https://developer.confluent.io/confluent-tutorials/joining-stream-stream/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/disb-confirm.txt](data/disb-confirm.txt) | Test messages, sent to Kafka topic `rf03.disb-confirm` |
| [data/disb-request.txt](data/disb-request.txt) | Test messages, sent to Kafka topic `rf03.disb-request` |

## Two new concepts first

**Event time**: when the event **actually happened**, as written in the message, e.g. `request_time`. It has nothing to do with when Flink **processes** the message.

**Watermark**: Flink's marker of "how far event time has progressed".

```sql
WATERMARK FOR request_time AS request_time - INTERVAL '5' SECOND
```

This means: `request_time` is the event time, and messages may be up to 5 seconds out of order. When the watermark reaches 10:40, Flink assumes every message before 10:40 has arrived.

## Key SQL (full version in [job.sql](job.sql))

```sql
FROM disb_request r
JOIN disb_confirm c
  ON r.request_id = c.request_id
 AND c.confirm_time BETWEEN r.request_time AND r.request_time + INTERVAL '30' MINUTE
```

- First condition, `r.request_id = c.request_id`: a regular join condition.
- Second condition, `BETWEEN ... AND ... + INTERVAL '30' MINUTE`: the **time range** that makes this an interval join.

**Why a time range?** A join on streams keeps both sides in state while waiting for the other side to arrive.

| | Regular join (only `ON r.id = c.id`) | Interval join (plus a time range) |
|---|---|---|
| How long rows stay in state | **Forever**, since the other side could arrive at any time | About 30 minutes; cleaned up once the watermark passes |
| State size | Grows without limit | Bounded |

After the join both time columns are still event-time attributes, and a sink accepts only one, so the job converts `confirm_time` with `CAST(c.confirm_time AS TIMESTAMP(3))`.

## Run (PowerShell)

**1. Create the input topics with 1 partition** (see the [top-level README](../README.md) for why)

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic rf03.disb-request --partitions 1
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic rf03.disb-confirm --partitions 1
```

**2. Send the sample data**

```powershell
docker exec kcat kcat -b broker:9092 -t rf03.disb-request -P -l "/examples/03. Routing & Filtering/03-interval-join/data/disb-request.txt"
docker exec kcat kcat -b broker:9092 -t rf03.disb-confirm -P -l "/examples/03. Routing & Filtering/03-interval-join/data/disb-confirm.txt"
```

What the sample data covers:

| Request | Requested | Confirmation | Confirmed | Gap | Expected |
|---|---|---|---|---|---|
| R001 | 10:00 | DISBURSED | 10:04 | 4 min | ✅ joined |
| R002 | 10:05 | DISBURSED | 10:50 | 45 min | ❌ more than 30 minutes |
| R003 | 10:10 | (none) | — | — | ❌ no other side |
| R004 | 10:20 | REJECTED | 10:21 | 1 min | ✅ joined (status is rejected) |

**3. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Routing & Filtering/03-interval-join/job.sql"
```

**4. Check the result**

```powershell
'db.getSiblingDB("rf").rf03_disb_matched.find().forEach(x => printjson(x))' | docker exec -i mongo mongosh --quiet
```

**5. Stop the job**: Flink UI → `rf03-interval-join` → Cancel Job

## Result

```
{
  _id: 'R001',
  amount: Decimal128('300000.00'),
  confirm_time: ISODate('2026-11-26T10:04:00.000Z'),
  loan_no: 'LN0001',
  minutes_to_confirm: 4,
  request_id: 'R001',
  request_time: ISODate('2026-11-26T10:00:00.000Z'),
  status: 'DISBURSED'
}
{
  _id: 'R004',
  amount: Decimal128('12000.00'),
  confirm_time: ISODate('2026-11-26T10:21:00.000Z'),
  loan_no: 'LN0004',
  minutes_to_confirm: 1,
  request_id: 'R004',
  request_time: ISODate('2026-11-26T10:20:00.000Z'),
  status: 'REJECTED'
}
```

As expected: R002 was not joined because it took more than 30 minutes, and R003 was not joined because it has no confirmation.

## Try it yourself

- Change 30 minutes to 60; R002 should then be joined too.
- To find the requests **not** confirmed within 30 minutes (R002, R003), an inner join is not enough; you need a `LEFT JOIN`. Switch to LEFT JOIN and watch when R002 and R003 are emitted and what they look like. Hint: Flink can only be sure that "nothing arrived in time" once the watermark has passed the range, so you will also need to send one later message to push the watermark forward.
