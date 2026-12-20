# Jaffle Shop finance models

A dbt project (DuckDB) that turns raw CDC events of `orders` and `payments`, plus the daily `customers` export,
into trusted models Finance can read: current-state orders and payments, customer history, and daily revenue
that matches Finance's own numbers.

## How to run

Everything runs in Docker. The only requirement is Docker (with Compose).

```bash
docker compose build
docker compose run --rm dbt
```

The second command runs `scripts/run_all.sh`, which starts from an empty warehouse and:

1. lands batch 1 as `landing/<table>/process_date=2018-04-13/` and builds on it (models + tests), then runs the unit tests;
2. builds batch 1 again and checks that nothing changed;
3. lands batch 2 as `process_date=2018-04-22` and builds again;
4. builds a second warehouse from all files in one run (the "full refresh on all the data");
5. runs the proof tests: every model of the incremental warehouse equals the full build.

It takes about a minute. The results are written to `outputs/` (committed):

| Folder | What |
|---|---|
| `outputs/after_batch_1/` | `build.log` and the core, mart and monitoring tables as CSV after batch 1 |
| `outputs/rerun_batch_1/` | The same after running batch 1 again, plus `compare.log` (every table: same) |
| `outputs/after_batch_2/` | `build.log` and the tables after batch 2 |
| `outputs/full_build/` | `build.log` of the full build |
| `outputs/proof.log` | The proof tests |

Single commands, inside the container:

```bash
docker compose run --rm dbt bash          # a shell with dbt ready, in /app
scripts/land_batch.sh batch_1 2018-04-13  # put one batch in the landing folder
dbt seed
dbt build --event-time-start 2018-04-13 --event-time-end 2018-04-14 --exclude test_type:unit
dbt test --select test_type:unit           # unit tests need the tables, so they run after the first build
dbt test --target proof --select tag:proof
```

Without Docker: `pip install -r requirements.txt`, `dbt deps`, then `DBT_PROFILES_DIR=. scripts/run_all.sh`.
On Linux the container runs as root, so the files it writes in the project folder belong to root.

## How the project is structured, and why

```
landing files ──> raw ──> staging ──> core ──> marts ──> Finance
 (date folders)   (bronze)  (silver)   (gold)    (gold)
                                                   └──> monitoring
```

| Layer | Models | Rule |
|---|---|---|
| Landing | `landing/<table>/process_date=YYYY-MM-DD/*.csv` | Files as they arrive, one folder per table and day. Read as text, never changed. |
| Raw | `raw_cdc_orders`, `raw_cdc_payments`, `raw_customer_exports` | Every row exactly as it landed, plus `_process_date`, `_source_file`, `_loaded_at`. Loaded one day at a time; a rerun of a day replaces that day. Never full-refreshed. The replay source for every fix. |
| Staging | `base_*_events` (views), `stg_order_events`, `stg_payment_events`, `stg_customer_exports` | All cleaning rules, once: types, timestamps in UTC, reject rules, one row per database change, personal data encrypted. |
| Core | `orders`, `payments`, `customers_history`, `customers` | Current state of each order and payment; every version of each customer. |
| Marts | `fct_orders`, `fct_payments`, `fct_daily_revenue` | Facts for dashboards and the Finance table. Finance's rule lives in one flag. |
| Monitoring | `mon_batch_audit`, `mon_hourly_volume`, `mon_layer_reconciliation`, `mon_finance_reconciliation` | Numbers the data team watches; tests on them are the alerts. |
| Restricted | `customers_with_email` | The only place an email is shown in clear. Private to the data engineering group. |

Why this shape:

- **Raw keeps everything.** Landing files can expire; raw cannot. Every later fix is "change the logic, reload the
  affected days from raw", so raw is append by day and protected with `full_refresh: false`.
- **Each rule lives in one place.** Typing and reject rules are in the base views (`cdc_reject_reason` macro), the
  winning-event rule in core, Finance's rule in `is_revenue_payment`. Nothing is copied.
- **Three clocks, three jobs.** `lsn` decides which event wins. `source_ts` / `updated_at` are business time (customer
  history "valid from"). `_loaded_at` is set once in raw and drives every incremental filter. No other model reads
  the clock, so a rebuild gives the same result.

### Models

| Model | Grain (key) | Materialization |
|---|---|---|
| `raw_*` | one row per row received | incremental, `microbatch` by `_process_date` (dbt-duckdb runs it as delete+insert per day) |
| `base_order_events`, `base_payment_events` | one row per raw row, typed, with `reject_reason` | view, private to the data engineering group |
| `stg_order_events`, `stg_payment_events` | one row per database change (`id`, `lsn`) | incremental merge; a replay that lands later never replaces the first copy |
| `stg_customer_exports` | one row per customer per export | incremental merge |
| `orders`, `payments` | one row per record (`order_id`, `payment_id`), deleted records kept and flagged | incremental merge with an lsn guard, enforced contract |
| `customers_history` | one row per customer version | incremental merge; old versions only get `valid_to` |
| `customers` | current customer version | view |
| `fct_orders`, `fct_payments` | one row per order / payment | incremental merge, rebuilt per changed order |
| `fct_daily_revenue` | order date × payment method | table with an enforced contract |

## Incremental approach, and what could break it

**Orders and payments.** CDC events can arrive twice (364 replays in this data), late, and out of order
(payment 1187: its older `pending` lands in batch 2, after its `success`).

1. Staging keeps one row per database change, `(id, lsn)`, first arrival kept. We dedupe on `(id, lsn)` and not on
   `event_id`, because the database sets `lsn`, while who sets `event_id` is not stated. A test checks that each
   `(id, lsn)` has exactly one `event_id`.
2. Core keeps the event with the highest `lsn` per record. Inside one run, `qualify` picks the newest event per id.
   Across runs, the merge only updates when `source.lsn >= target.lsn`
   (`merge_update_condition`), so an older event never replaces a newer one. `>=` (not `>`) lets a reload rewrite
   the same event with new logic. Without the guard, payments 1187, 1206, 1305, 1482 and 1925 would end up `pending`, and
   deleted order 253 would come back as `completed`.
3. A delete is kept as `is_deleted = true` (soft delete), for orders and payments. The delete event carries only the
   id, so the other columns (customer and created date; order, method and amount for a payment) are filled from the
   record's other events. If the delete lands first, it is filled when those events arrive.

**Customer history.** Each export is compared with the stored open version of each customer. A change starts a new
version at the source `updated_at`, not at the export date, because the export runs late: customer 100 changed email on
10 Apr, but the change only appears in the batch 2 export. A customer missing from an export is a delete from that
export's date, and keeps its last test flag; if it comes back, it gets a new version from the export date. Only
exports newer than the last stored one are read, so reading an old landing day again cannot rewrite history. A test
stops customer history and the facts if an export has more than 5% fewer rows than the previous one, so a cut file
cannot delete many customers.

**Facts.** A fact row depends on more than its own record: order 1995 turned `completed` on 16 Apr, so its two
payments must show the new order status although they did not change. Each run rebuilds every order whose order,
payments or customer changed (`changed_orders` macro), then merges. The facts keep one load time per input
(`_order_loaded_at`, `_payment_loaded_at`, `_customer_loaded_at`), so inputs loaded at different times are not missed.

**Proof.** `scripts/run_all.sh` builds batch 1 then batch 2 into `dev.duckdb`, and all files at once into
`full.duckdb`. The proof tests (`tests/proof/`) compare every staging, core and mart model both ways with `except all`,
ignoring only `_loaded_at`. All 9 pass. Running batch 1 twice gives the same tables (`outputs/rerun_batch_1/compare.log`).

**What could break it**

- A source that stops assigning `lsn` in commit order (another database, a connector change). The assumption is one
  PostgreSQL database with one log for both tables.
- A connector that sends a resend with a new `event_id` and a new `lsn` would create a second change. The `(id, lsn)`
  test does not catch that case; only the volume monitor would.
- A payment moved to another order: the old order's payment summary in `fct_orders` is not rebuilt.
- A wrong `lsn` or `ingested_at` cannot be corrected by a reload, because the merge guards compare on them. That
  needs a full refresh of the model.
- A new encryption key: the encrypted email changes for everyone, so every customer would get a new version. A key
  change needs a full refresh of `stg_customer_exports` and `customers_history`.
- A malformed CSV row stops the load of that landing day. This is on purpose: the file is fixed or re-sent, not
  partly loaded.
- Debezium snapshot rows usually share one `lsn` in Postgres. That is fine here because the key is `(id, lsn)`, but a
  record with two snapshot rows would collide.
- Someone running `--full-refresh` on staging or core while raw misses old files. Raw itself cannot be full-refreshed.
- `on_schema_change` set to `sync_all_columns`: a column taken out of a model would be dropped from the stored table
  with its history. The project uses `append_new_columns` everywhere.
- A `dbt build` with no `--event-time-start` on an empty warehouse makes microbatch walk every day from `begin`
  (2018-04-09) to today. Always pass the dates on a first build.

## Every difference from Finance, and the most likely cause

`fct_daily_revenue` matches Finance on 27 of 31 cells (10 to 16 Apr). The 4 other cells are all 13 Apr:

| Date | Method | Finance orders | Our orders | Finance $ | Our $ | Difference |
|---|---|---|---|---|---|---|
| 2018-04-13 | bank_transfer | 52 | 42 | 1,592.00 | 1,461.00 | -131.00 |
| 2018-04-13 | coupon | 57 | 48 | 944.00 | 805.00 | -139.00 |
| 2018-04-13 | credit_card | 279 | 240 | 9,086.00 | 7,862.00 | -1,224.00 |
| 2018-04-13 | gift_card | 40 | 30 | 1,324.00 | 1,059.00 | -265.00 |

**Cause:** no payment events at all on 13 Apr from 10:00 to 13:59 UTC, in either batch, while order events continue
as normal. 67 orders created in that window have no payment events (66 of them are not deleted). Finance reads the
app database, which has those payments; our CDC feed lost them. This is a gap in the source feed, not in the models,
and we do not invent the missing payments.

**How it is handled:** `mon_hourly_volume` flags the four empty hours, the Finance test fails on any other
difference, and the gap is listed in the `known_data_issues` seed (DI-001: the four cells, and the payment table for
10 to 13 h on 13 Apr). A listed cell is excused only while our numbers stay below Finance's, the only way missing
payments can show. So the build stays green while the gap stays visible in `mon_finance_reconciliation` (`status = 'known issue DI-001'`). After the source team replays
those payments, the normal incremental run picks them up and the four cells match. The seed rows are then removed.

Other points that match Finance but are worth knowing:

- Payment 2186 is **-$39** (apple_pay, success). Finance counts it, so we keep it; a test warns on amounts ≤ 0 (3 zero
  amounts and this one).
- Orders of users 900, 901 and 902 have no customer in any export. Finance counts them, so an unknown customer is
  treated as not a test customer (left join), and a `relationships` test warns.
- Finance uses the **current** test flag of the customer. `fct_orders` also has `is_test_at_order` (the flag valid at
  order time, from `customers_history`), in case Finance changes the rule.

## Tests

| Where | What |
|---|---|
| Staging | `(id, lsn)` unique; `op` in r/c/u/d; one `event_id` per change; statuses only move forward in `lsn` order (warn); amounts ≥ 1 cent (warn); customer export not more than 5% shorter than the previous one (error, stops customer history and the facts) |
| Rejected rows | `rejected_order_rows`, `rejected_payment_rows`: rows staging skips (unknown op; id, lsn, user id or order id missing, not a whole number or too big; a timestamp that does not cast; no status; a payment without method or with an amount that is not whole cents). `store_failures` keeps the rows of the last 7 days in a table with the reason and the landing date; warn above 0, error above 100. Raw keeps every row for good |
| Core | primary keys (contract + tests); accepted statuses and methods (warn); `relationships` (warn); customer versions never overlap (`dbt_utils.mutually_exclusive_ranges`), one open version per customer; real records: payments 1187, 1206, 1305, 1482, 1925 stay `success`, order 253 stays deleted |
| Marts | unique keys; daily revenue matches Finance (`tests/finance/daily_revenue_matches_finance.sql`, checked once data has landed past Finance's last day); the daily table adds up to the revenue payments |
| Monitoring | every layer count and the revenue sum agree (error); no empty hour where traffic is usual (warn, known issues excluded) |
| Unit tests | bad rows get their reason (`'12.50'` is rejected, not rounded; an id too big; no method) and a time with an offset is converted to UTC; a replay is kept once and a delete gets its customer; the newest event wins and a delete flags the order; Finance's order rule, a deleted payment not counted; a customer deleted from one export and back in the next |
| Proof | every model of the incremental build equals the full build (`--target proof`) |

`try_cast('12.50' as bigint)` returns 13 in DuckDB, silently. Whole-number columns therefore use `safe_bigint`, which
accepts only digits, and the unit test checks it.

## Fixing data: reloads by date and record

Every fix is: change the logic, then reload what it touched from raw. The reload vars can be combined freely:

| Var | Meaning |
|---|---|
| `reload_start`, `reload_end` | landing dates (`_process_date`) to reprocess |
| `reload_order_ids`, `reload_payment_ids`, `reload_customer_ids` | records to reprocess (a list or one id); each model applies the ids of its own keys and skips its input when none apply |

Dates and ids combine with AND. Any reload replaces the normal "new rows only" filter. Facts rebuild the orders whose
events landed on the reload dates or match the reload ids. `reload_end` without `reload_start` stops with an error.

What a reload does not do:

- It never removes rows; it only merges. Rows that should go away (a bad file already loaded, rows a new rule
  rejects) need a full refresh of the models after raw: `dbt build -s stg_order_events+ --full-refresh`. Raw keeps
  every file, so this is always possible.
- `customers_history` does not read the reload vars: it is rebuilt from staging, which keeps every export:
  `dbt run -s customers_history --full-refresh`, then `dbt build -s fct_orders+ --vars '{reload_customer_ids: [...]}'`.

```bash
# a parsing fix for one landing day, and everything after it
dbt build -s stg_payment_events+ --vars '{reload_start: "2018-04-13", reload_end: "2018-04-13"}'
# two payments
dbt build -s stg_payment_events+ --vars '{reload_payment_ids: [1187, 2186]}'
# a new or changed column on one model: reload its dates, in chunks on a large table
dbt run -s orders --vars '{reload_start: "2018-04-01", reload_end: "2018-04-30"}'
# raw itself: re-read one landing day from the files (customer history ignores exports older than its last one)
dbt run -s tag:raw --event-time-start 2018-04-13 --event-time-end 2018-04-14
```

How it works: `reload_where()` builds the input filter of each incremental model: new rows on a normal run, else the
reload dates and ids.

There is no column-only reload. On BigQuery a `MERGE` that updates rows is billed for the whole partitions it
touches, all columns, however few columns it sets, so updating one column saves little over reloading the same dates.
The cost of a changed column is cut by touching fewer partitions (the date filter), by keeping rules that change in
views or small aggregates instead of large stored tables, and by a dry run before a large backfill.

A bad landing day (values that pass the reject rules but are wrong, such as doubled amounts) is handled by pausing
the run, not by a list in the code, so it works at any hour without a code change:

1. Turn off the scheduled trigger; nothing new is built.
2. Get the fixed file from the source team and put it in the same landing day folder.
3. Re-read that day into raw (`dbt run -s tag:raw --event-time-start ... --event-time-end ...`), then reload the
   models after raw for that day (`reload_start` / `reload_end`).
4. If the fixed events carry a later `ingested_at`, or the bad file had rows the fixed one does not, use the full
   refresh above instead of the reload.
5. Turn the trigger back on.

## Personal data

- Names and phone numbers are dropped in staging: no model needs them.
- The email is encrypted in staging, once, and stays encrypted in every layer. The encryption is deterministic (the
  same email always gives the same value), so joins and change tracking still work: customer 100's email change shows
  as a new version. `email_domain` stays in clear; it shows test accounts (`test.invalid`).
- `customers_with_email` (restricted schema) decrypts it, for the few roles that need it. It is private to the data
  engineering group, so no mart can read it. On BigQuery the schema gets `grants` for those roles; DuckDB has no grants.
- **Locally** the key is a fake value from the `dev_pii_key` seed, and the "encryption" is only a stand-in that shows
  the flow (`pii_encrypt` / `pii_decrypt` macros): it is base64, readable without the key. The seed exists only on the
  DuckDB targets; the macros switch on the adapter.
- **In production (BigQuery)** the same macros call `deterministic_encrypt` / `deterministic_decrypt_string` with a
  KMS-wrapped keyset read from `source('secure', 'pii_keyset')`. The SQL then holds only the wrapped keyset, which is
  useless without KMS permission, so who can decrypt is set by KMS, not by dbt. The key is never put in an
  environment variable: dbt would write it into the compiled SQL, the logs and the query history.
- Raw keeps the export as it landed, names and phones included, so in production the raw schema is restricted: few
  people, masking for humans, audit logs.
- Erasure: one key per customer would allow crypto-shredding (delete the key, every copy becomes unreadable).

## Assumptions

1. All timestamps are UTC (the profile sets the DuckDB time zone to UTC; a value with an offset is converted).
2. `lsn` is unique per change and grows with commit order. Orders and payments come from one PostgreSQL database
   with one log.
3. A replay is an exact copy: same `event_id`, `lsn` and values; only `ingested_at` and often `kafka_offset` differ
   (305 replays have a new offset, 59 land in both batches).
4. A deleted order or payment is never re-created with the same id.
5. Finance uses the current `is_test` of the customer, and counts orders of unknown customers.
6. Revenue uses the order's created date in UTC, so a later change to an order can change a past day.
7. Amounts stay in cents until the marts, where they become dollars as `decimal(18,2)`.
8. The 13 Apr gap is a source outage. We report it and do not invent payments.
9. Each batch is one landing day: batch 1 = 2018-04-13 (last landing day in it), batch 2 = 2018-04-22.

## What I would add next

- **BigQuery as the production target.** Raw: `insert_overwrite` on `_process_date` partitions. The lsn guard has no
  `merge_update_condition` in dbt-bigquery, so the merge source must union the stored rows and keep the highest lsn.
  Landing files in GCS as external tables with hive partitioning. PII with KMS as above, and policy tags on raw.
- Reload ids from a table (semi-join) for large lists, instead of an `in (...)` list.
- More known records in `seeds/known_record_states.csv` (checked by `tests/core/late_pending_does_not_overwrite_success.sql`). The files in `data/` are the fixed test data: before each deploy, build them from scratch with `scripts/run_all.sh` and check that every test passes. The seed and this test are off on the production target, which must be named `prod`. A unit test cannot cover the merge guards: it checks the rows the model selects, not the merge.
- An `on-run-end` hook that writes `results` (status, rows, time per model) to a run log table, with an alert on
  failed or slow models.
- Export health in monitoring (row count, change count and delay of each customer export).
- Slim CI: `dbt build -s state:modified+ --defer`, and a check that a logic change on an incremental model comes
  with a reload plan.
- Source freshness on the landing folder, and a completeness test (landing dates vs raw dates).
