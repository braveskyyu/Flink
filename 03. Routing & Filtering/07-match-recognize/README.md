<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 03-07 MATCH_RECOGNIZE: find a pattern in an event stream

[⬆ Examples home](../../README.md) | [03. Routing & Filtering](../README.md)

**Scenario**: card testing. After obtaining a card number, a fraudster first charges a tiny amount to check whether the card works, then immediately makes a large purchase. The pattern to detect:

> On the same card, **a transaction < 5 immediately followed by a transaction > 1000**, both within **10 minutes**.

```
rf07.card-txn (Kafka) ─► MATCH_RECOGNIZE (per card: "small → large") ─► rf.rf07_card_testing_alert (MongoDB, primary key card_no + large_txn_id)
```

Reference: [Pattern match with MATCH_RECOGNIZE](https://developer.confluent.io/confluent-tutorials/pattern-matching/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/card-txn.txt](data/card-txn.txt) | Test messages, sent to Kafka topic `rf07.card-txn` |

## Key SQL (full version in [job.sql](job.sql))

```sql
SELECT *
FROM card_txn
MATCH_RECOGNIZE (
  PARTITION BY card_no                 -- (1) look for the pattern per card
  ORDER BY event_time                  -- (2) sort by event time
  MEASURES                             -- (5) what to output for a match
    S.txn_id AS small_txn_id, S.amount AS small_amount, S.event_time AS small_time,
    L.txn_id AS large_txn_id, L.amount AS large_amount, L.event_time AS large_time
  ONE ROW PER MATCH                    -- (6) one output row per match
  AFTER MATCH SKIP PAST LAST ROW       -- (7) where to continue after a match
  PATTERN (S L) WITHIN INTERVAL '10' MINUTE   -- (3) the pattern: S immediately followed by L, within 10 minutes
  DEFINE                               -- (4) what S and L rows look like
    S AS S.amount < 5,
    L AS L.amount > 1000
);
```

(The end-of-line comments above are for explanation only; in [job.sql](job.sql) all comments are placed outside the statement.)

**Reading it in the order (1) → (4) is easier than the written order:**

| Step | Clause | Meaning |
|---|---|---|
| (1) | `PARTITION BY card_no` | Each card is an independent sequence |
| (2) | `ORDER BY event_time` | The sequence is sorted by event time (must be a time attribute, ascending) |
| (3) | `PATTERN (S L)` | The shape to find: one S immediately followed by one L. Works like a regular expression: `S+` means one or more S, `S{3}` exactly 3 |
| (3) | `WITHIN INTERVAL '10' MINUTE` | The whole pattern must complete within 10 minutes |
| (4) | `DEFINE` | Defines S and L: S is a transaction < 5, L is a transaction > 1000 |
| (5) | `MEASURES` | Fields to output for a match; `S.txn_id` is the txn_id of the row matched as S |
| (6) | `ONE ROW PER MATCH` | One output row per match (the only mode Flink supports) |
| (7) | `AFTER MATCH SKIP PAST LAST ROW` | After a match, continue after its last row, so one transaction is never used in two matches |

**`PATTERN (S L)` means "immediately followed by"**: if any other transaction sits between S and L, it is not a match.

## Run (PowerShell)

**1. Create the input topic with 1 partition** (pattern matching waits for the watermark; see the [top-level README](../README.md))

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic rf07.card-txn --partitions 1
```

**2. Send the sample data**

```powershell
docker exec kcat kcat -b broker:9092 -t rf07.card-txn -P -l "/examples/03. Routing & Filtering/07-match-recognize/data/card-txn.txt"
```

What the sample data covers:

| Card | Transactions | Expected | Why |
|---|---|---|---|
| CARD-A | 1.00 (10:00) → 2500 (10:03) | ✅ match | Small immediately followed by large, 3 minutes apart |
| CARD-B | 1.00 (10:01) → 2000 (10:31) | ❌ | 30 minutes apart, more than 10 |
| CARD-C | 50 (10:04) → 3000 (10:06) | ❌ | 50 is not small (not < 5) |
| CARD-D | 2.00 → 20 → 1500 (10:05 – 10:08) | ❌ | A 20 transaction sits between the small and the large one, so not "immediately" |
| CARD-E | 30 (11:00) | — | A normal transaction and the last one in the file. It moves the watermark to 10:59:55, so every earlier transaction, including CARD-B's at 10:31, gets processed |

**3. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Routing & Filtering/07-match-recognize/job.sql"
```

**4. Check the result**

```powershell
'db.getSiblingDB("rf").rf07_card_testing_alert.find().forEach(x => printjson(x))' | docker exec -i mongo mongosh --quiet
```

**5. Stop the job**: Flink UI → `rf07-match-recognize` → Cancel Job

## Result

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

Only CARD-A matches, as expected.

Primary key `(card_no, large_txn_id)`: one card can match several times, each time with a different large transaction, so "card number + large transaction id" identifies one alert.

## What the last message (CARD-E) does

`MATCH_RECOGNIZE` sorts each card's transactions **by event time** before matching, so a transaction is only processed once the watermark has reached it (watermark = latest event time seen − 5 seconds). The last message in a file is therefore never processed itself; it only moves the watermark forward for the messages before it.

- With CARD-E (11:00) as the last message, the watermark ends at **10:59:55**, so every other transaction is processed.
- Without CARD-E, the last message is CARD-B's 10:31 transaction and the watermark ends at **10:30:55**. CARD-A's match (10:00 and 10:03) is **still emitted**, because both are before 10:30:55. Only the 10:31 transaction stays unprocessed, which changes nothing here because it does not complete a match.

In production data keeps flowing, so the watermark keeps moving.

## Try it yourself

- Allow other transactions between the small and large ones for CARD-D: use `PATTERN (S M* L)` and add `M AS M.amount <= 1000` to DEFINE. Run again; CARD-D should match too.
- Change `WITHIN INTERVAL '10' MINUTE` to `'1' HOUR`. Does CARD-B match?
- Remove the last line (CARD-E) from `card-txn.txt` and run again (clear the data first). CARD-A is still matched, as explained above. Then send `{"txn_id":"K011","card_no":"CARD-F","amount":1.00,"merchant":"SHOP","event_time":"2026-11-26 12:00:00"}` and `{"txn_id":"K012","card_no":"CARD-F","amount":5000.00,"merchant":"SHOP","event_time":"2026-11-26 12:02:00"}` from Kafka UI: this match is only emitted after one more, later message arrives.
