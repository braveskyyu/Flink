<p align="right"><b>English</b> | <a href="README_CN.md">中文</a></p>

# 05-02 Restart strategy and a poison message

[⬆ Examples home](../../README.md) | [05. Fault Tolerance & Recovery](../README.md)

**Scenario**: the upstream system sends the amount as text. One message has `"12x.50"`, which is not a number. The job fails on it, restarts, reads the same message again, fails again, and after 3 restarts gives up. Then a fixed version sends bad messages to a "dead letter" collection and keeps running.

```
ft02.txn ─► CAST(amount AS DECIMAL) ─► ✗ fails on "12x.50" ─► restart ×3 ─► FAILED          (job.sql)

ft02.txn ─► TRY_CAST(amount AS DECIMAL) ─┬─ valid   ─► ft.ft02_account_totals_fixed        (job-fixed.sql)
                                         └─ invalid ─► ft.ft02_bad_txn (dead letters)
```

## Files

| File | Purpose |
|---|---|
| [job.sql](job.sql) | The job that fails: `CAST` and a restart strategy of 3 attempts |
| [job-fixed.sql](job-fixed.sql) | The fixed job: `TRY_CAST`, valid rows aggregated, invalid rows to a dead letter collection |
| [data/txn.txt](data/txn.txt) | 5 transactions, sent to Kafka topic `ft02.txn`; the 3rd one (`P03`) has the amount `"12x.50"` |

## Key SQL

[job.sql](job.sql):

```sql
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '3';
SET 'restart-strategy.fixed-delay.delay' = '5 s';

INSERT INTO account_totals
SELECT acct_no, COUNT(*) AS txn_count, SUM(CAST(amount AS DECIMAL(17, 2))) AS total_amount
FROM txn
GROUP BY acct_no;
```

[job-fixed.sql](job-fixed.sql):

```sql
CREATE TEMPORARY VIEW txn_parsed AS
SELECT txn_id, acct_no, amount, TRY_CAST(amount AS DECIMAL(17, 2)) AS amount_num
FROM txn;

-- in an EXECUTE STATEMENT SET:
INSERT INTO account_totals SELECT ... FROM txn_parsed WHERE amount_num IS NOT NULL GROUP BY acct_no;
INSERT INTO bad_txn        SELECT ... FROM txn_parsed WHERE amount_num IS NULL;
```

- `CAST` throws an error when the text is not a number; `TRY_CAST` returns `NULL` instead.
- A **dead letter** collection keeps the bad messages, with a reason, so someone can look at them later. The job itself keeps running.

## Run (PowerShell, from the examples folder)

> Run these commands in **Windows PowerShell**, not in cmd (Command Prompt): several of them use PowerShell syntax and fail in cmd.

**1. Create the topic with 1 partition** (so the messages are read in file order and the result is always the same)

```powershell
docker exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ft02.txn --partitions 1
```

**2. Send the data and submit the failing job**

```powershell
docker exec kcat kcat -b broker:9092 -t ft02.txn -P -l "/examples/05. Fault Tolerance & Recovery/02-restart-strategy/data/txn.txt"
```

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/02-restart-strategy/job.sql"
```

**3. Watch the job in the Flink UI** (<http://localhost:8081>) → `ft02-restart-strategy`

Within about 20 seconds it goes `RUNNING` → `RESTARTING` → `RUNNING` → … → **`FAILED`**. The **Exceptions** tab lists **4** failures: the first run plus 3 restarts. The root cause is the same every time:

```
java.lang.NumberFormatException: For input string: '12x.50'.
```

Each restart goes back to the last checkpoint, reads `P03` again and fails again. Restarting helps with temporary problems (a lost machine, a network glitch), but not with bad data.

**4. Check what was written before the failure**

```powershell
'db.getSiblingDB("ft").ft02_account_totals.find().sort({_id:1}).forEach(x => print(x._id+"  count="+x.txn_count+"  total="+x.total_amount))' | docker exec -i mongo mongosh --quiet
```

```
A1001  count=1  total=100.00
A1002  count=1  total=250.00
```

Only `P01` and `P02` got through. `P04` and `P05` were never processed, because the job never got past `P03`.

**5. Submit the fixed job**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/05. Fault Tolerance & Recovery/02-restart-strategy/job-fixed.sql"
```

**6. Check both collections**

```powershell
'db.getSiblingDB("ft").ft02_account_totals_fixed.find().sort({_id:1}).forEach(x => print(x._id+"  count="+x.txn_count+"  total="+x.total_amount)); print("--- bad ---"); db.getSiblingDB("ft").ft02_bad_txn.find().forEach(x => print(x._id+"  "+x.acct_no+"  amount="+x.amount+"  reason="+x.reason))' | docker exec -i mongo mongosh --quiet
```

```
A1001  count=1  total=100.00
A1002  count=2  total=400.00
A1003  count=1  total=75.00
--- bad ---
P03  A1001  amount=12x.50  reason=amount is not a number
```

All 4 valid transactions are counted, and `P03` is kept aside in `ft02_bad_txn`.

**7. Stop the job**: Flink UI → `ft02-restart-strategy-fixed` → Cancel Job. (`ft02-restart-strategy` has already failed.)

## Summary

| | Temporary failure (lost TaskManager, network) | Bad data (poison message) |
|---|---|---|
| Does a restart help? | Yes, the next attempt usually works ([case 1](../01-checkpoint-auto-restart/README.md)) | No, the same message fails every time |
| What to do | Choose a restart strategy with enough attempts and delay | Handle bad data in the SQL: `TRY_CAST`, `COALESCE`, filters, a dead letter table |

For JSON that cannot be parsed at all, the Kafka source option `'json.ignore-parse-errors' = 'true'` skips the message (used in [01-01](../../01.%20Kafka%20to%20MongoDB/01-basic-pipeline/README.md)). The message is then silently dropped; a dead letter table keeps it.
