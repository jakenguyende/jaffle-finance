# Jaffle Shop finance models

A dbt project (DuckDB, in Docker) that turns the CDC events of `orders` and `payments`, plus the daily `customers`
export, into models Finance can trust: the current state of every order and payment, the history of every customer,
and daily revenue that matches Finance's own numbers.

To run it: `docker compose run --rm dbt` ([How to run](#10-how-to-run)).

## Contents

1. [The goal: numbers Finance can trust](#1-the-goal-numbers-finance-can-trust)
2. [What a reliable data flow needs](#2-what-a-reliable-data-flow-needs)
3. [What the data told us](#3-what-the-data-told-us)
4. [The design](#4-the-design)
5. [Every data problem has a rule](#5-every-data-problem-has-a-rule)
6. [Detect, contain, fix, then prevent](#6-detect-contain-fix-then-prevent)
7. [Tests](#7-tests)
8. [Fixing data: reload by date or record](#8-fixing-data-reload-by-date-or-record)
9. [Personal data](#9-personal-data)
10. [How to run](#10-how-to-run)
11. [Assumptions, limits and next steps](#11-assumptions-limits-and-next-steps)

## 1. The goal: numbers Finance can trust

"Trusted" means Finance can use the numbers without checking them by hand. Getting the models right is one part of
that. The other parts are how the flow behaves when the data is wrong, and how fast we know about it. So the design
starts from what a reliable flow needs, then from what this data actually does, and only then picks the models.

## 2. What a reliable data flow needs

| Criterion | What it means here | How this project meets it |
|---|---|---|
| **Accuracy** | The CDC rules are right: order, duplicates, deletes, late events | One row per database change `(id, lsn)`; the highest `lsn` wins; deletes kept as a flag; merge guards so a late, older event never wins ([4.2](#42-the-rules-that-make-it-correct)) |
| **Reproducibility** | Running a batch twice changes nothing, and the daily runs give the same result as one build over all files | No model reads the clock except the load time in raw; the proof tests compare the daily build with a full build ([7](#7-tests)) |
| **Replayability** | Any model can be rebuilt from what arrived | Raw keeps every row with its landing day and is never full-refreshed; every fix is "change the logic, reload from raw" ([8](#8-fixing-data-reload-by-date-or-record)) |
| **Handling data problems** | A known kind of problem never breaks the flow and never silently changes a number | Schema change, bad values, duplicates, late and out-of-order events, deletes, missing data, a short export, a bad file: each has a rule ([5](#5-every-data-problem-has-a-rule)) |
| **Quality in every layer** | Rules are checked where the data is made, not only at the end | Tests on staging, core and marts; unit tests for the tricky logic |
| **Reconciliation** | Totals carry from layer to layer, and match Finance | `mon_layer_reconciliation` (error if a count or sum differs); `mon_finance_reconciliation` and a test against Finance's numbers |
| **Observability** | We see a missing hour or a short export before Finance does | `mon_hourly_volume`, `mon_batch_audit`, rejected rows kept with their reason; tests on them are the alerts |
| **Security** | Personal data is readable only by the few who need it | Names and phones dropped; email encrypted once in staging, decrypted only in a restricted view ([9](#9-personal-data)) |

## 3. What the data told us

Each design choice comes from something in the files:

| Found in the data | Example | So the design must |
|---|---|---|
| The same change arrives twice | 364 replays: same `event_id` and `lsn`, later `ingested_at` | keep one row per change, the first copy |
| Changes arrive late and out of order | payment 1187: its older `pending` lands in batch 2, after its `success` from batch 1 | let the highest `lsn` win, whatever the arrival order |
| A delete carries only the id | order 493's delete (`data/batch_1/cdc_orders.csv:436`): customer and created date empty | keep the delete as a flag and fill it from the order's other events |
| Customers come as a full daily export, not as events | a deleted customer is simply missing from the next export; customer 100's email change of 10 Apr only shows in the 22 Apr export | compare exports to find changes and deletes; date a change by its `updated_at` |
| A column appears later | `gateway` is only in the batch 2 payment files | read a column that may not exist yet as null |
| Text that looks like a number is not always one | `try_cast('12.50' as bigint)` gives 13 in DuckDB, without an error | type with strict rules and reject, never round |
| A whole hour of payments is missing | 13 Apr, 10:00 to 13:59 UTC: no payment events, while orders keep coming | watch volume per hour and explain every gap to Finance |
| Odd but valid records | payment 2186 is -$39; users 900, 901 and 902 are in no export | follow Finance's rule (it counts both) and warn |

## 4. The design

### 4.1 Layers

```
landing files ──> raw ──> staging ──> core ──> marts ──> Finance
 (day folders)                                   └──> monitoring
```

| Layer | Models | Its one job |
|---|---|---|
| Landing | `landing/<table>/process_date=YYYY-MM-DD/*.csv` | The files as they arrived, one folder per table and day |
| Raw | `raw_cdc_orders`, `raw_cdc_payments`, `raw_customer_exports` | Every row as it landed, plus `_process_date`, `_source_file`, `_loaded_at`. Loaded one day at a time; a rerun of a day replaces that day. Never full-refreshed: the replay source for every fix |
| Staging | `base_*_events` (views), `stg_order_events`, `stg_payment_events`, `stg_customer_exports` | All cleaning rules, once: types, UTC times, reject reasons, one row per database change, email encrypted |
| Core | `orders`, `payments`, `customers_history`, `customers` | The current state of each order and payment; every version of each customer |
| Marts | `fct_orders`, `fct_payments`, `fct_daily_revenue` | Facts for Finance; Finance's revenue rule lives in one flag, `is_revenue_payment` |
| Monitoring | `mon_batch_audit`, `mon_hourly_volume`, `mon_layer_reconciliation`, `mon_finance_reconciliation` | The numbers the data team watches |
| Restricted | `customers_with_email` | The only place the email is shown in clear |

Three principles hold it together:

- **Raw keeps everything.** Landing files can expire; raw cannot. Every later fix replays from raw.
- **Each rule lives in one place.** Typing and reject rules in the base views, the winning-event rule in core,
  Finance's rule in one flag. Nothing is copied.
- **Three clocks, three jobs.** `lsn` decides which change wins. `updated_at` / `source_ts` is business time (when a
  customer version starts). `_loaded_at` is our load time and drives every incremental run. No other model reads the
  clock, so a rebuild gives the same result.

### 4.2 The rules that make it correct

**Orders and payments: from events to current state.**

1. **One row per database change.** Staging dedupes on `(id, lsn)`, not on `event_id`: the database sets `lsn`, while
   who sets `event_id` is not stated. A test checks that each `(id, lsn)` has exactly one `event_id`.
2. **The first copy of a change is kept.** When a replay of the same change arrives in a later run, the merge only
   updates if the new copy's `ingested_at` is the same or earlier (`<=`). So a replay never replaces the original,
   a reload of the same file can still rewrite it, and the result does not depend on the order files arrive in.
3. **The highest `lsn` wins.** Core keeps the newest change per order or payment. Across runs the merge only updates
   when the new `lsn` is the same or higher (`>=`), so payment 1187's late `pending` cannot overwrite its `success`.
   Without this guard, payments 1187, 1206, 1305, 1482 and 1925 would end up `pending`, and deleted order 253 would
   come back as `completed`.
4. **A delete is a flag, not a missing row.** `is_deleted = true`, with the customer and created date filled from the
   record's other events, so a deleted order still sits on its day and with its customer. If the delete lands before
   those events, it is filled when they arrive.

**Customers: from daily exports to versions.** Each export is compared with each customer's current stored version.

- A changed email or test flag starts a new version at the source `updated_at`, not at the export date, because the
  export runs late: customer 100's new email starts on 10 Apr 17:00, although it arrived with the 22 Apr export.
- A customer missing from an export is deleted from that export's date and keeps its last test flag; if it comes
  back, it gets a new version.
- Only exports newer than the last stored one are read, so reading an old export again cannot rewrite history.

**Facts: rebuilt per changed order.** A fact row depends on more than its own record: when an order changes, its
payments must show the new order status although they did not change. Each run rebuilds every order whose order,
payments or customer changed, then merges.

**Finance's rule, in one flag.** An order counts in revenue when it is not deleted, not returned, and its customer is
not a test customer today; a payment counts when it is a success on such an order (`is_revenue_payment`).
`fct_orders` also keeps `is_test_at_order`, the flag valid when the order was placed, in case Finance changes the rule.

## 5. Every data problem has a rule

| Problem | Rule | Where |
|---|---|---|
| A new column in the files | Raw reads files by column name and adds new columns to its table; staging reads a column that is not there yet as null, so the same code runs before and after it arrives | `landing_select`, `column_or_null`, `on_schema_change: append_new_columns` |
| A value of the wrong type | Strict typing; the row gets a reject reason and stays out of staging; rejected rows are kept with the reason and the landing day | `safe_int`, `safe_bigint`, `cdc_reject_reason`; `rejected_*_rows` tests (warn above 0, error above 100) |
| Duplicate events | One row per `(id, lsn)`, first copy kept | `stg_*_events` |
| Late and out-of-order events | The highest `lsn` wins, guarded in the merge | `orders`, `payments` |
| Deletes | Kept as a flag, filled from the record's other events | `stg_*_events`, `orders`, `payments` |
| Missing data | Events per hour against the usual count for that hour | `mon_hourly_volume` (warn; a known issue is excused) |
| A short customer export | An export more than 5% shorter than the previous one stops customer history and the facts, so a cut file cannot delete many customers | `customer_export_not_short` (error) |
| A bad file already loaded | Pause the run, get the fixed file, reload that day ([8](#8-fixing-data-reload-by-date-or-record)) | the scheduler; reload vars |
| Our numbers differ from Finance's | The build fails, unless the cell is listed as a known issue and our numbers are lower (the only way missing payments can show) | `daily_revenue_matches_finance`, `known_data_issues` seed |

## 6. Detect, contain, fix, then prevent

Catching a problem once is not enough: each incident should leave a rule behind, so the same kind of problem is
caught on its own next time. Applied to the real incident in this data:

| Step | The 13 Apr payment gap |
|---|---|
| **Problem** | On 13 Apr no payment events arrived from 10:00 to 13:59 UTC, while order events kept coming. 67 orders of that window have no payment. |
| **Detect** | `mon_hourly_volume` flags the four empty hours. The Finance test fails on the four cells of 13 Apr. |
| **Contain** | The on-call engineer pauses the scheduled run, so no new numbers reach Finance until the cause is known. |
| **Fix** | The gap is in the source feed: Finance reads the app database, which has those payments; our CDC feed lost them. We do not invent payments. The source team re-sends them; they arrive as late events, and the normal run picks them up. |
| **Prevent** | The volume check stays for every future hour. While the gap is open, it is listed in `known_data_issues` (DI-001), so the build is green but the gap stays visible in `mon_finance_reconciliation`. When the payments arrive, the seed rows are removed. |

The result today: `fct_daily_revenue` matches Finance on 27 of 31 cells (10 to 16 Apr). The 4 others are 13 Apr:

| Method | Finance orders | Our orders | Finance $ | Our $ | Difference |
|---|---|---|---|---|---|
| bank_transfer | 52 | 42 | 1,592.00 | 1,461.00 | -131.00 |
| coupon | 57 | 48 | 944.00 | 805.00 | -139.00 |
| credit_card | 279 | 240 | 9,086.00 | 7,862.00 | -1,224.00 |
| gift_card | 40 | 30 | 1,324.00 | 1,059.00 | -265.00 |

## 7. Tests

Tests check whole sets of rows, not only single values:

| Kind | Example | Catches |
|---|---|---|
| Values | `accepted_values` on status, `not_null` on keys | a new status from the source |
| Grain | `unique` on `order_id`; one `event_id` per `(id, lsn)`; customer versions never overlap | a merge that added a second row |
| Layer totals | clean, distinct changes in raw = staging; staging ids = core; core = facts (`mon_layer_reconciliation`) | rows lost or doubled between layers |
| Money totals | the daily table adds up to the revenue payments | a join that drops or doubles a payment |
| Completeness | payment events per hour; export not more than 5% shorter | the 13 Apr gap; a cut export |
| External truth | our daily revenue against `finance_daily_revenue.csv` | any rule that differs from Finance's |
| Logic (unit tests) | `'12.50'` is rejected, not rounded; a replay is kept once; the newest event wins; Finance's rule; a customer deleted and back | a logic change that breaks a rule |
| Known records | `seeds/known_record_states.csv`: payment 1187 stays `success`, order 253 stays deleted | a broken merge guard, on a build from scratch |
| Proof | every staging, core and mart model of the daily build equals one build over all files | stale rows from late events; anything incremental gets wrong |

Data tests run right after the model they check; an error skips everything downstream, so a broken table does not
reach Finance. Unit tests run before their model, on made-up rows.

The files in `data/` are the fixed test data: before each deploy, build them from scratch (`scripts/run_all.sh`) and
every test must pass. The known-record seed and its test are off on the production target (`prod`), where those ids
mean nothing.

## 8. Fixing data: reload by date or record

Every fix is: change the logic, then reload what it touched from raw.

| Var | Reloads |
|---|---|
| `reload_start`, `reload_end` | these landing days (`reload_end` defaults to `reload_start`) |
| `reload_order_ids`, `reload_payment_ids`, `reload_customer_ids` | these records; each model uses only the ids of its own columns |

```bash
# a parsing fix for one landing day, and everything after it
dbt build -s stg_payment_events+ --vars '{reload_start: "2018-04-13"}'
# two payments
dbt build -s stg_payment_events+ --vars '{reload_payment_ids: [1187, 2186]}'
# a changed column on one model: reload its dates, in chunks on a large table
dbt run -s orders --vars '{reload_start: "2018-04-01", reload_end: "2018-04-30"}'
```

- A reload only merges, it never removes rows. Rows that should go away (a bad file already loaded, rows a new rule
  rejects) need a full refresh of the models after raw: `dbt build -s stg_order_events+ --full-refresh`. Raw keeps
  every file, so this is always possible.
- There is no column-only reload: on BigQuery a `MERGE` is billed for every column of the partitions it touches,
  however few columns it sets. A changed column is made cheap by touching fewer partitions (the date filter), by
  keeping rules that change in views or small tables, and by a dry run before a large backfill.

A bad file already loaded (values that pass the rules but are wrong, such as doubled amounts):

1. Turn off the scheduled run.
2. Put the fixed file in the same landing day folder.
3. Re-read that day into raw (`dbt run -s tag:raw --event-time-start 2018-04-13 --event-time-end 2018-04-14`), then
   reload the models after raw for that day.
4. If the fixed file has fewer rows than the bad one, use the full refresh above instead of the reload.
5. Turn the scheduled run back on.

## 9. Personal data

- The email is encrypted once, in staging, and stays encrypted in every layer. It is the one example in this project:
  the same `pii_encrypt` macro works on any column. Names and phone numbers are dropped because no model needs them.
- The encryption is deterministic (the same value always gives the same result), so joins and change tracking still
  work on the encrypted column.
- `customers_with_email` decrypts it, for the few who need it. It is private to the data engineering group, so no
  Finance model can read it.
- **Locally** the key is a fake value from a seed and the "encryption" is base64: a stand-in that shows the flow.
- **In production (BigQuery)** the same macros call `deterministic_encrypt` with a key held by Cloud KMS, so who can
  decrypt is decided by KMS permissions, not by dbt. Raw keeps the export as it landed, so the raw schema is limited
  to a few people.

**Future work: personal data by configuration.** Today the model calls `pii_encrypt` on the email itself. The next
step is to say in each model's yml which of its columns are personal, and let one macro at the end of the model
encrypt them, so no model calls `pii_encrypt` by hand:

```yaml
# models/staging/staging.yml
- name: stg_customer_exports
  columns:
    - name: email
      config: {meta: {pii: true}}
    - name: phone
      config: {meta: {pii: true}}
```

```sql
-- models/staging/stg_customer_exports.sql: the model selects plain columns, the macro does the rest
with final as (
    select customer_id, lower(trim(email)) as email, phone, is_test, ...
    from {{ ref('raw_customer_exports') }}
)
select {{ apply_pii(this_model_columns) }} from final

-- macros/pii.sql (pseudo code)
{% macro apply_pii(columns) %}
    {% for column in columns %}                   {# the model's output columns, read from its yml #}
        {% if column.meta.pii %}
            {{ pii_encrypt(column.name) }} as {{ column.name }}
        {% else %}
            {{ column.name }}
        {% endif %}
        {{ "," if not loop.last }}
    {% endfor %}
{% endmacro %}
```

A test then checks that every column marked `pii` holds encrypted values, so a new personal column cannot slip
through in clear.

## 10. How to run

Everything runs in Docker. Run from the project folder:

```bash
docker compose run --rm dbt
```

This runs `scripts/run_all.sh`, which starts from an empty warehouse and:

1. lands batch 1 as `process_date=2018-04-13` and builds it (models and tests), then runs the unit tests;
2. builds batch 1 again and checks that nothing changed;
3. lands batch 2 as `process_date=2018-04-22` and builds again;
4. builds a second warehouse from all files in one run;
5. runs the proof tests: the daily build equals the full build.

It takes about a minute. The results are in `outputs/`:

| Folder | What |
|---|---|
| `outputs/after_batch_1/`, `outputs/after_batch_2/` | `build.log` and the core, mart and monitoring tables as CSV |
| `outputs/rerun_batch_1/` | the same after running batch 1 again, and `compare.log` (every table: same) |
| `outputs/full_build/` | `build.log` of the build over all files |
| `outputs/proof.log` | the proof tests |

One command at a time, in a shell inside the container:

```bash
docker compose run --rm dbt bash
```

```bash
dbt build -s stg_order_events+ --vars '{reload_order_ids: [253]}'
```

Our daily revenue next to Finance's:

```bash
docker compose run --rm dbt dbt show --limit 50 --inline "select f.order_date, f.payment_method, f.order_count as finance_orders, o.order_count as our_orders, f.amount as finance_amount, o.amount as our_amount from {{ ref('finance_daily_revenue') }} as f left join {{ ref('fct_daily_revenue') }} as o on o.order_date = f.order_date and o.payment_method = f.payment_method order by 1, 2"
```

A SQL tool can open `warehouse/dev.duckdb` directly; open it read-only, or the next dbt run cannot write to it.

## 11. Assumptions, limits and next steps

**Assumptions**

1. All timestamps are UTC; a value with an offset is converted.
2. `lsn` is unique per change and grows with commit order: orders and payments come from one PostgreSQL database.
3. A replay is an exact copy: same `event_id`, `lsn` and values; only `ingested_at` and often `kafka_offset` differ.
4. A deleted order or payment is never re-created with the same id.
5. Finance uses the customer's current test flag and counts orders of unknown customers.
6. Revenue uses the order's created date in UTC, so a later change to an order can change a past day.
7. Each batch is one landing day: batch 1 = 2018-04-13, batch 2 = 2018-04-22.

**What could break it**

- A source that stops assigning `lsn` in commit order (another database, a connector change).
- A wrong `lsn` or `ingested_at` cannot be fixed by a reload, because the merge guards compare on them; that needs a
  full refresh of the model.
- A new encryption key changes every encrypted email, so every customer would get a new version; a key change needs
  a full refresh of customer staging and history.
- A first build without `--event-time-start` makes raw walk every day from 2018-04-09 to today. Always pass the dates
  on a first build.

**Next steps**

- BigQuery as the production target: raw with `insert_overwrite` on day partitions, landing files in GCS as external
  tables, and the merge guards written into the merge source (dbt-bigquery has no `merge_update_condition`).
- Personal data by configuration: each model marks its personal columns in the yml, and one macro encrypts them
  ([9](#9-personal-data)).
- More known records in the seed, checked on the test data before each deploy.
- A run log table from `on-run-end` results, with an alert on failed or slow models.
- Source freshness on the landing folder, and export health in monitoring.
- Slim CI: `dbt build -s state:modified+ --defer`, and a check that a logic change on an incremental model comes with
  a reload plan.
