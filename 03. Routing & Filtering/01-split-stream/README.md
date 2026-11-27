<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 03-01 Split: route one stream into several

[⬆ Examples home](../../README.md) | [03. Routing & Filtering](../README.md)

**Scenario**: all transactions arrive on one topic. Downstream teams only care about their own channel: the ATM team wants ATM transactions, the internet banking team wants ONLINE transactions, and everything else goes to a separate collection.

```
                                ┌─ channel = 'ATM'    ─► rf.rf01_txn_atm
rf01.txn-all ─► Flink job ───────┼─ channel = 'ONLINE' ─► rf.rf01_txn_online
 (Kafka)                        └─ everything else    ─► rf.rf01_txn_other     (MongoDB)
```

Reference: [Split a stream into substreams](https://developer.confluent.io/confluent-tutorials/splitting/flinksql/)

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The Flink SQL job |
| [data/txn-all.txt](data/txn-all.txt) | Test messages, sent to Kafka topic `rf01.txn-all` |

## Key SQL (full version in [job.sql](job.sql))

```sql
EXECUTE STATEMENT SET
BEGIN
INSERT INTO txn_atm    SELECT * FROM txn_all WHERE channel = 'ATM';
INSERT INTO txn_online SELECT * FROM txn_all WHERE channel = 'ONLINE';
INSERT INTO txn_other  SELECT * FROM txn_all WHERE channel IS NULL OR channel NOT IN ('ATM', 'ONLINE');
END;
```

- **Splitting = one `INSERT ... WHERE` per output.**
- **`EXECUTE STATEMENT SET`** combines the INSERTs into **one job**: Kafka is read once and the rows are fanned out to the three branches. Three separately submitted jobs would read Kafka three times and use 3 slots.
- **Catch-all branch**: the last INSERT uses `NOT IN` plus `IS NULL`, so every transaction ends up somewhere. Without it, transactions whose `channel` is BRANCH, GIRO or NULL would be **silently dropped**.
- All three sinks use `txn_id` as the primary key, which becomes `_id` in MongoDB.

## Run (PowerShell)

**1. Send the sample data** (6 transactions over the ATM, ONLINE, BRANCH and GIRO channels)

```powershell
docker exec kcat kcat -b broker:9092 -t rf01.txn-all -P -l "/examples/03. Routing & Filtering/01-split-stream/data/txn-all.txt"
```

**2. Submit the job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/03. Routing & Filtering/01-split-stream/job.sql"
```

**3. Check the result** (or open the three collections of database `rf` in Compass)

```powershell
'const d=db.getSiblingDB("rf"); ["rf01_txn_atm","rf01_txn_online","rf01_txn_other"].forEach(n=>{print("--- "+n); d[n].find().sort({_id:1}).forEach(x=>print(x._id+"  "+x.channel+"  "+x.amount))})' | docker exec -i mongo mongosh --quiet
```

**4. Stop the job**: Flink UI (<http://localhost:8081>) → `rf01-split-stream` → Cancel Job

## Result

```
--- rf01_txn_atm
T001  ATM  200.00
T005  ATM  100.00
--- rf01_txn_online
T002  ONLINE  1500.00
T004  ONLINE  88.50
--- rf01_txn_other
T003  BRANCH  50000.00
T006  GIRO  2300.00
```

All 6 transactions were routed, none missing and none duplicated. Each document looks like this:

```
{ _id: 'T001', txn_id: 'T001', acct_no: 'A1001', channel: 'ATM', amount: Decimal128('200.00'), ccy: 'SGD', event_time: '2026-11-26 09:00:00' }
```

Open the job graph in the Flink UI to see **one source fanning out to three sinks**.

## Try it yourself

- Add a transaction with `"channel":null` to the data and confirm it lands in `rf01_txn_other`.
- Remove the `txn_other` INSERT and run again (clear the data first, see the [top-level README](../README.md)). Where did the BRANCH and GIRO transactions go? (Nowhere: they were dropped.)
