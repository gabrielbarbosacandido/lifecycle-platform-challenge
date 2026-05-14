# Lifecycle Platform — SMS Reactivation Pipeline

Replaces the manual ~9-hour analyst workflow for the SMS reactivation
campaign with a dbt + Airflow 3 pipeline. Everything is wired so the
DAG can be brought up locally with one `docker compose up`.

## Repository layout

```
lifecycle-platform-challenge/
├── pyproject.toml                 # Poetry — Airflow 3, Cosmos, dbt, test deps
├── Dockerfile / docker-compose.yml
├── .env.example
├── config/
│   └── logging.yaml               # stdlib dictConfig (JSON in prod, console in dev)
├── src/lifecycle/                 # importable Python package
│   ├── logging_config.py          # configure_logging(), LogContext, JsonFormatter
│   ├── esp_client.py              # Protocol from the brief (do not modify)
│   ├── esp_factory.py             # build_esp_client() — HTTP backend by default
│   ├── campaign_sender.py         # Part 2 deliverable
│   ├── audience_validator.py      # Part 3 task 2
│   ├── notifications.py           # Slack body rendering
│   ├── reporting.py               # write_run_summary() to BigQuery
│   └── ml_freshness.py            # Part 4 freshness check
├── dags/
│   └── sms_reactivation_dag.py    # Airflow 3 DAG (Cosmos + 4 tasks + ML gate)
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml / packages.yml
│   ├── macros/get_run_date.sql
│   ├── seeds/segment_thresholds.csv
│   ├── models/
│   │   ├── bronze/_sources.yml          # raw + ml_predictions sources
│   │   ├── silver/stg_*.sql             # cleaned, deduped, typed
│   │   └── gold/audience_sms_reactivation.sql
│   └── tests/                            # singular guardrails
└── tests/                                # pytest suite (>=80% coverage)
```

## Standards applied across the project

- **Docstrings + type hints only.** Google-style docstrings, no other
  comments. SQL uses dbt YAML descriptions for documentation.
- **Structured logging.** Every entry point calls
  `lifecycle.logging_config.configure_logging()` once; everything else
  uses `logging.getLogger(__name__)`. JSON in prod, console in dev,
  selected by `LIFECYCLE_LOG_FORMAT`. Run-level context (campaign_id,
  run_date) is enriched onto every record via `LogContext`.
- **Unit tests for every Python module.** `pytest --cov=lifecycle` enforced
  at 80% coverage. DAG-level integrity checks live in
  [tests/test_dag_integrity.py](tests/test_dag_integrity.py).
- **Poetry-managed deps.** Airflow 3, `astronomer-cosmos`, `dbt-core`, and
  `dbt-bigquery` are pinned in [pyproject.toml](pyproject.toml).
- **Docker compose for Airflow 3.** The full Airflow 3 service set
  (api-server, scheduler, triggerer, dag-processor) plus Postgres comes
  up with one command.

## Running locally

### With Docker (recommended)

```bash
cp .env.example .env
mkdir -p secrets && cp <your-sa>.json secrets/gcp-sa.json

docker compose up --build -d
docker compose logs -f airflow-scheduler
```

Airflow UI: <http://localhost:8080> (default `admin` / `admin`).

### Without Docker (dbt only)

```bash
poetry install
export GCP_PROJECT_ID=lifecycle-marketing-dev
export DBT_DATASET=lifecycle_marketing_dev
export RAW_DATASET=raw_marketplace
export ML_DATASET=ml_predictions

poetry run dbt deps    --project-dir dbt --profiles-dir dbt
poetry run dbt seed    --project-dir dbt --profiles-dir dbt
poetry run dbt build   --project-dir dbt --profiles-dir dbt

poetry run dbt run --project-dir dbt --profiles-dir dbt \
  --select tag:audience \
  --vars '{run_date: "2026-05-06"}'
```

### Tests

```bash
poetry run pytest
poetry run pytest --no-cov        # quick run
poetry run pytest tests/test_dag_integrity.py   # only the DAG smoke test
```

## Pipeline architecture

```
                          ┌────────────────────────────────┐
                          │   check_ml_freshness_task      │
                          │   (Part 4 — gate, never skip)  │
                          └──────────────┬─────────────────┘
                                         ▼
                      ┌──────────────────────────────────────┐
                      │   build_audience  (Cosmos task group)│
                      │   bronze → silver → gold + tests     │
                      └──────────────┬───────────────────────┘
                                     ▼
                      ┌──────────────────────────────────────┐
                      │   validate_audience_task             │
                      │   empty? > 2× historical avg?        │
                      └──────────────┬───────────────────────┘
                                     ▼
                      ┌──────────────────────────────────────┐
                      │   send_campaign_task                 │
                      │   batches of 100, retries on 429,    │
                      │   per-campaign sent log dedup        │
                      └──────────────┬───────────────────────┘
                                     ▼
                      ┌──────────────────────────────────────┐
                      │   report_run_task → slack_notify     │
                      │   write to reporting table + Slack   │
                      └──────────────────────────────────────┘
```

DAG defaults: schedule `0 5 * * *`, 2 retries × 5-minute delay per task,
DAG SLA of 3 hours (alerts at 08:00 UTC).

## Audience SQL — criteria-to-code mapping

The compiled query for [audience_sms_reactivation](dbt/models/gold/audience_sms_reactivation.sql)
implements all eight criteria from the brief:

| # | Criterion                                      | Where in the model                       |
|---|------------------------------------------------|------------------------------------------|
| 1 | last_login > 30 days ago                       | `eligible_profiles`                      |
| 2 | subscription_status = 'churned'                | `eligible_profiles`                      |
| 3 | ≥ 3 searches in past 90 days                   | `recent_searches` CTE + `having`         |
| 4 | phone is non-null                              | `eligible_profiles` (silver also trims)  |
| 5 | sms_consent = TRUE                             | `eligible_profiles`                      |
| 6 | NOT in suppression list                        | `audience` LEFT JOIN + IS NULL anti-join |
| 7 | dnd_until NULL or in the past                  | `eligible_profiles`                      |
| 8 | Idempotent                                     | `get_run_date()` macro (DATE-anchored)   |

Output columns: `renter_id, email, phone, last_login, search_count, days_since_login, as_of_date, segment, predicted_conversion_probability, model_version, applied_threshold`.

## Part 2 — campaign sender

[src/lifecycle/campaign_sender.py](src/lifecycle/campaign_sender.py)

- `MAX_BATCH_SIZE = 100`, `MAX_RETRIES = 5`.
- Retries on `429` *and* `5xx` with **full-jitter exponential backoff**
  (`random.uniform(0, base * 2**attempt)` capped at 30 s).
- Per-campaign sent log (`{campaign_id, sent_renters: [...]}` JSON) with
  atomic temp-file rename — re-runs do not double-send.
- One batch's failure is recorded and skipped; the rest of the run
  continues.
- Returns `{total_sent, total_failed, total_skipped, elapsed_seconds}`.

## Part 3 — DAG

[dags/sms_reactivation_dag.py](dags/sms_reactivation_dag.py) — Airflow 3
`@dag` decorator, four tasks plus the Part 4 gate:

1. `check_ml_freshness_task` — gates the run on the ML score table when
   ML scoring is enabled.
2. `build_audience` (Cosmos task group) — `dbt build` of bronze → silver
   → gold with tests after each model.
3. `validate_audience_task` — empty / > 2× historical avg checks; raises
   `AudienceValidationError` to block the send.
4. `send_campaign_task` — calls `execute_campaign_send`.
5. `report_run_task` + `slack_notify` — persist to
   `reporting.campaign_run_log`, post the rendered summary.

## Part 4 — ML integration (design)

### 1. Audience query

The same `audience_sms_reactivation.sql` model now joins
`stg_renter_send_scores` and applies a per-segment threshold from the
[segment_thresholds.csv](dbt/seeds/segment_thresholds.csv) seed:

```sql
left join {{ ref('segment_thresholds') }} cfg
       on cfg.segment = '{{ var("reactivation_segment") }}'
left join {{ ref('stg_renter_send_scores') }} scores
       on scores.renter_id = e.renter_id
      and (cfg.ml_model_name is null or scores.model_version = cfg.ml_model_name)
      and scores.scored_date = e.as_of_date
...
where not use_ml_scores
   or (
       predicted_conversion_probability is not null
       and predicted_conversion_probability >= coalesce(segment_threshold, default_threshold)
   )
```

Two dbt vars drive the behavior:

- `reactivation_use_ml_scores` (bool) — gate is on/off at runtime.
- `reactivation_segment` (string) — selects which row of the
  `segment_thresholds` seed to apply.

This handles the "second model in 6 weeks" requirement without any
schema change: the DS team adds a row to the seed
(`new_market_renters,new_market_v1,0.45`), and a new DAG variant runs
with `--vars '{reactivation_segment: "new_market_renters"}'`. Threshold
tuning is a seed PR, not an SQL refactor.

### 2. DAG dependency on model freshness

`check_ml_freshness_task` runs first and either:

- Reports `is_fresh = True` and instructs the dbt task group to set
  `reactivation_use_ml_scores: true` via `--vars`.
- Reports `is_fresh = False` and **falls back to running without the
  ML filter**, plus tags the Slack summary so the lifecycle team sees
  what happened.

The freshness check itself is a single BigQuery query against
`ml_predictions.renter_send_scores` filtered to `scored_at >= run_date`.
A row count of zero is the staleness signal.

### 3. Handling model pipeline delays

The brief's tradeoff: *sending without scores wastes volume; not sending
loses revenue.* The implementation lands on **fall back to unscored** as
the default — losing the day's send is the worse outcome, and the
audience model already filters with strong behavioral signals (recent
searches + churned status) that proxy for intent.

For teams that prefer to *wait* on ML before sending, the gate is
trivially swappable for an Airflow `ExternalTaskSensor` against the ML
DAG, with `mode="reschedule"` and a `timeout` slightly under the SLA.
The fallback decision is policy, not architecture.

## Tests / guardrails

dbt schema tests (uniqueness, not_null, accepted_values, accepted_range)
and three singular tests in [dbt/tests/](dbt/tests/) enforce compliance
invariants explicitly, even after future SQL refactors:

- [audience_no_suppressed_renters.sql](dbt/tests/audience_no_suppressed_renters.sql)
- [audience_all_have_sms_consent.sql](dbt/tests/audience_all_have_sms_consent.sql)
- [audience_dnd_respected.sql](dbt/tests/audience_dnd_respected.sql)

Python unit tests live under [tests/](tests/) — one file per `lifecycle`
module, plus DAG integrity checks. `pytest` is configured to fail under
80% coverage.

## Part 5 — Observability design

The pipeline is a hand-off chain: warehouse → dbt → audience → ESP → reporting
table → Slack. Any link can fail silently, so observability is split across
**three telemetry surfaces**:

1. **Airflow native metrics** (StatsD → Datadog) — DAG/task health,
   scheduler liveness, dagbag parse errors.
2. **Custom application metrics** emitted by `src/lifecycle/*` — audience
   shape, ESP outcomes, ML freshness.
3. **Warehouse-level reconciliation** — daily SQL probes against
   `reporting.campaign_run_log` and the sent-log files.

Wire-up is via Airflow's `[metrics]` section pointing at the Datadog Agent's
StatsD listener (`statsd_on=True`, `statsd_host=datadog-agent`,
`statsd_port=8125`, `statsd_prefix=airflow`). Custom metrics use the
`datadog` Python client inside `lifecycle.metrics` (a thin StatsD wrapper to
be added in the next iteration — interface is documented below so callers
can adopt it the day it lands).

### 5.1 — Datadog metrics & alerts

Naming convention: `lifecycle.<component>.<measurement>` for custom metrics,
`airflow.<subsystem>.<measurement>` for native ones. Every metric carries
the tags `campaign_id`, `run_date`, `env` (dev/staging/prod), and where
relevant `segment` (Part 4 audience segmentation).

**Airflow native metrics** — set in `airflow.cfg` `[metrics]` block:

| Metric | Type | What it tells you | Alert threshold | Priority |
|---|---|---|---|---|
| `airflow.scheduler.heartbeat` | counter | Scheduler is alive and processing | < 1 tick / 30 s for 5 min | **P1 page** |
| `airflow.dagbag.import_errors` | gauge | DAG file failed to parse | `> 0` for the lifecycle DAG | **P1 page** |
| `airflow.dag_processing.last_duration` | gauge | DAG-processor lag | `> 60 s` sustained 10 min | P2 ticket |
| `airflow.dagrun.duration.success.sms_reactivation_audience` | timer | Successful run wall-clock | p95 `> 2 ×` 14-day rolling baseline for 2 runs | P3 ticket |
| `airflow.dagrun.duration.failed.sms_reactivation_audience` | timer | Failed run wall-clock | any value (i.e., DAG failed) | **P1 page** |
| `airflow.ti.finish.sms_reactivation_audience.<task>.failed` | counter | Per-task failure | `> 0` after final retry | **P1 page** |
| `airflow.executor.queued_tasks` | gauge | Backpressure | `> 5` for 10 min | P2 ticket |
| `airflow.executor.open_slots` | gauge | Worker headroom | `< 1` for 10 min | P2 ticket |
| `airflow.sla_email_notification_failure` | counter | SLA monitor itself broken | `> 0` | P2 ticket |

The DAG-level SLA (3 hours, configured in `default_args`) is the
**single hard deadline** — alert at 08:00 UTC if the run hasn't finished.
Anything earlier is signal, not failure.

**Custom application metrics** — emitted from inside the tasks:

| Metric | Type | Where emitted | Alert threshold | Priority |
|---|---|---|---|---|
| `lifecycle.audience.size` | gauge | `validate_audience_task` | `< 50%` of 14-day rolling avg | P2 ticket |
| `lifecycle.audience.size` | gauge | `validate_audience_task` | `> 200%` (validator already raises) | **P1 page** if it slipped past |
| `lifecycle.audience.deviation_ratio` | gauge | `validate_audience_task` | logged for trend, no direct alert | — |
| `lifecycle.esp.batch.duration_ms` | distribution | `_send_with_retry` | p95 `> 5 s` for 5 min | P2 ticket |
| `lifecycle.esp.batch.attempts` | distribution | `_send_with_retry` | p95 `>= 3` for 5 min (escalating retry storm) | P2 ticket |
| `lifecycle.esp.batch.status_code` | counter (tag: `status`) | `_send_with_retry` | `4xx + 5xx / total > 5%` over 15 min | **P1 page** |
| `lifecycle.esp.batch.status_code` (5xx only) | counter | `_send_with_retry` | `> 5` events in 5 min → ESP outage suspected | **P1 page** |
| `lifecycle.esp.send.total_sent` | counter | end of `execute_campaign_send` | rate `< 50%` of 14-day baseline | P1 page |
| `lifecycle.esp.send.total_failed` | counter | end of `execute_campaign_send` | `> 100` per run | **P1 page** |
| `lifecycle.esp.send.total_skipped` | counter | end of `execute_campaign_send` | `total_skipped / audience_size > 30%` | P3 ticket |
| `lifecycle.esp.send.elapsed_seconds` | timer | end of `execute_campaign_send` | p95 `> 2 ×` 14-day baseline for 2 runs | P3 ticket |
| `lifecycle.dbt.audience_build.duration_seconds` | timer | Cosmos task | `> 30 min` for any single model | P3 ticket |
| `lifecycle.dbt.test.failed` | counter | Cosmos test tasks | `> 0` (Cosmos already fails the task) | **P1 page** |
| `lifecycle.dbt.source_freshness.failed` | counter | source-freshness gate | `> 0` | P2 ticket |
| `lifecycle.ml.freshness.is_fresh` | gauge (0/1) | `check_ml_freshness_task` | `= 0` for 3 consecutive runs | P2 ticket → DS team |
| `lifecycle.ml.fallback_active` | gauge (0/1) | `check_ml_freshness_task` | `= 1` for 3 consecutive runs | P2 ticket |
| `lifecycle.suppression_list.size` | gauge | post-`build_audience` probe | `< 50%` of yesterday — likely upstream bug | **P1 page** |
| `lifecycle.dnd.active_count` | gauge | post-`build_audience` probe | trend only | — |

**Synthetic / reconciliation alerts** — Datadog log monitor or scheduled
SQL probes (a tiny separate DAG running at 09:00 UTC):

| Probe | Query | Threshold | Priority |
|---|---|---|---|
| Today's run row exists | `select count(*) from reporting.campaign_run_log where run_date = current_date()` | `= 0` after 08:30 UTC | **P1 page** |
| No renter sent twice in 24 h | `... having count(distinct run_date) > 1` | any rows | **P1 page** |
| Sent log vs reporting agreement | compare on-disk sent log size to `total_sent` for the run | divergence `> 1%` | P2 ticket |
| ESP API health probe | external Datadog HTTP check on the ESP | non-200 for 3 min | P2 ticket (informs the on-call before the DAG runs) |

Dashboards are split into three views: **Pipeline health** (Airflow native +
DAG SLA timeline), **Send funnel** (audience size → sent → failed → skipped
stacked over time, segmented by `segment`), and **ESP behavior** (batch
duration distribution, status-code stack, retry-attempt heatmap). The send
funnel is the dashboard the lifecycle team looks at; the ESP behavior view
is what pages on-call.

### 5.2 — Detecting and preventing double-sends

The pipeline already has **four layered defenses** against the same renter
receiving the same campaign twice. Each layer covers a failure mode the
others can't:

1. **`max_active_runs=1` on the DAG** ([dags/sms_reactivation_dag.py](dags/sms_reactivation_dag.py))
   — Airflow refuses to start a second concurrent run for the same DAG.
   This blocks the most common case: a manual re-trigger while the
   previous run is still going.
2. **Logical-date-keyed sent log** —
   `sent_renters__{campaign_id}__{ds}.json`. Because the path embeds the
   logical date, an Airflow retry of the same DAG run reuses the same
   file, and `SentLog._load()` rebuilds the in-memory set before any send
   happens. Even if the previous attempt died after sending 7 of 10
   batches, the retry skips those 7.
3. **Atomic JSON writes** in `SentLog._persist()` — temp-file +
   `os.replace`. A crash mid-write cannot leave the log in a corrupted,
   half-truncated state that would later be re-interpreted as "nothing
   sent yet."
4. **Per-batch idempotency key sent to the ESP** *(planned extension)* —
   `HttpESPClient.send_batch()` will attach a header
   `Idempotency-Key: {campaign_id}:{ds}:{batch_index}`. Modern ESPs
   (Braze, Iterable, Twilio) dedupe server-side on this key for ~24 h.
   This is the layer that survives **even an entire host failure**: if
   the Airflow worker dies after the HTTP call left the box but before
   the sent-log was updated, the retry sends the *same* `Idempotency-Key`
   and the ESP returns 200 without re-delivering.

For an even stronger guarantee in multi-environment setups (e.g., staging
and prod accidentally pointing at the same ESP campaign), a **distributed
lock** keyed `campaign_send:{campaign_id}:{ds}` should be acquired at the
start of `send_campaign_task` and held for the duration. A Postgres
advisory lock on the Airflow metadata DB is the cheapest option:
`SELECT pg_try_advisory_lock(hashtext('campaign_send:reactivation:2026-05-06'))`
returns false if anything else already holds it, and the task fails fast.

**Detection** — three queries run as a daily reconciliation DAG at
09:00 UTC:

```sql
-- Any renter who appears as 'sent' for the same campaign on two distinct days?
select renter_id, array_agg(run_date order by run_date) as days
from reporting.campaign_send_audit
where campaign_id = 'sms_reactivation'
  and run_date >= current_date() - 1
group by renter_id
having count(distinct run_date) > 1;

-- Sent-log file size vs reporting count — they should match exactly.
select run_date, total_sent
from reporting.campaign_run_log
where run_date = current_date();
-- ... compared against `wc -l sent_renters__sms_reactivation__YYYY-MM-DD.json`

-- ESP-side count vs our count (via ESP API export, when available)
```

Implementing the per-renter audit table (`reporting.campaign_send_audit`,
one row per `(renter_id, campaign_id, run_date, batch_index, sent_at)`)
costs roughly 1 KB per renter per send, but it's the only thing that can
*detect* a double-send after the fact. Without it, you're trusting the
prevention layers — which is fine until they're not, and by then there's
no audit trail.

### 5.3 — ESP outage mid-send: circuit breaker & recovery

**Failure modes** to design for:

- **Hard outage** — ESP returns 5xx on every batch. Today the sender
  retries 5× per batch with backoff before declaring failure, then moves
  on to the next batch. With a 100,000-renter audience that's
  `1000 batches × 5 retries × ~30 s p95 backoff ≈ 41 hours`. We blow the
  3-hour SLA before noticing anything.
- **Slow degradation** — ESP returns 503 on ~30% of requests. Each batch
  succeeds eventually, but throughput collapses and partial sends pile up.
- **Timeout cliff** — connection establishes but no response. The
  `requests` timeout (`LIFECYCLE_ESP_TIMEOUT_SECONDS = 10`) caps each
  attempt, but `5 retries × 10 s × 1000 batches = ~14 hours` of dead time.
- **Wrong endpoint after credential rotation** — every batch returns 401.
  Sender treats 401 as non-retriable (correct), but burns the entire
  audience to `total_failed` in one pass.

**Strategy** — a circuit breaker at the *run* level, layered on top of
the existing per-batch retries:

```text
                              ┌── consecutive_batch_failures = 0 ──┐
                              ▼                                    │
                         ┌── CLOSED ──┐                             │
   batch fails ────────► │  (normal)  │ ────────► batch succeeds ──┘
                         └─────┬──────┘
                               │ 3 consecutive batch failures
                               ▼
                          ┌── OPEN ──┐
                          │ skip all │ ────► after 60 s ──┐
                          │ batches  │                    │
                          └──────────┘                    ▼
                                                 ┌── HALF-OPEN ──┐
                                                 │ probe 1 batch │
                                                 └──────┬────────┘
                                                        │
                                          probe ok ───► CLOSED
                                          probe fails ► OPEN (back off ×2)
```

Concretely, the planned change to
[campaign_sender.py](src/lifecycle/campaign_sender.py):

- Track `consecutive_batch_failures` across the loop in
  `execute_campaign_send`.
- When it hits `CIRCUIT_OPEN_THRESHOLD = 3`, stop sending and mark all
  remaining batches as **deferred** (a third counter alongside
  `total_failed`). Deferred batches are *not* recorded in the sent log,
  so the next DAG run automatically picks them up.
- After `CIRCUIT_HALF_OPEN_AFTER = 60 s`, send one probe batch. On
  success, close the circuit and resume; on failure, open again with
  doubled wait, capped at 10 minutes.
- If the circuit stays open longer than `CIRCUIT_GIVE_UP_AFTER = 10 min`,
  abandon the run, emit `lifecycle.esp.circuit.gave_up = 1`, and let the
  task fail. The deferred audience is recovered by the *next* scheduled
  run — the sent-log filter naturally skips what already went out.

**Recovery is implicit** — because `SentLog` records every successful
batch the moment it lands, the next run reads the same audience, filters
out everything already sent, and continues from the failure point.
No manual SQL surgery, no "resend just these renters" CSV. For severe
outages spanning multiple days, the lifecycle team triggers the DAG
manually with the same logical date; the sent log makes that idempotent.

**Pre-flight health check** — `send_campaign_task` issues a `GET /health`
to the ESP before the first batch. A non-200 there short-circuits the
task, raises `AirflowSkipException`, and posts to Slack. This converts
the "ESP is dead and we wasted 41 hours retrying" failure mode into a
"ESP is dead, we knew in 200 ms" alert. The probe costs one HTTP call
per run.

**Alerting tiers** for ESP behavior:

| Signal | Action |
|---|---|
| Single batch retry on 429 | log only |
| 3 consecutive batch failures | open circuit, page on-call (P2) |
| Circuit gave up | DAG fails, page on-call (P1) |
| ESP `/health` non-200 at task start | skip task, P2 ticket |
| `lifecycle.esp.circuit.opens` `> 1 / day` for 3 days | P3 ticket → review ESP contract / capacity |

### Thresholds reference

All thresholds are tuned for the existing 3–4×/week, ~tens-of-thousands-of-renters
campaign volume. They live as Airflow Variables so they can be re-tuned
without a deploy:

| Variable | Default | Drives |
|---|---|---|
| `audience_anomaly_multiplier` | `2.0` | spike check in `validate_audience_task` |
| `audience_min_size_pct_of_baseline` | `0.5` | drop check (Datadog monitor query) |
| `esp_error_rate_threshold` | `0.05` | P1 alert on 4xx+5xx fraction |
| `esp_circuit_open_threshold` | `3` | consecutive batch failures before opening |
| `esp_circuit_half_open_after_seconds` | `60` | initial wait before probe |
| `esp_circuit_give_up_after_seconds` | `600` | abandon run after this long open |
| `ml_fallback_consecutive_runs_warn` | `3` | escalate to DS team |
| `dag_sla_hours` | `3` | DAG-level SLA (also in `default_args`) |
| `reconciliation_dag_offset_minutes` | `90` | runs at 06:30 UTC, after main DAG should be done |

## Assumptions

The implementation pins the following on purpose so they can be challenged
in review rather than buried as defaults:

- **Warehouse is BigQuery.** The brief specifies it; profiles, partitioning
  (`partition_by={'field': 'as_of_date'}`), and the BigQuery-specific
  `current_date()` / `date_sub` syntax follow from there.
- **Audience volume is "tens of thousands of renters per run," not millions.**
  This is what justifies a synchronous-loop sender with a JSON sent log on
  the worker disk. At million-scale the sender would need async I/O,
  worker pool parallelism, and the sent log would move off-disk.
- **The ESP is HTTP/JSON with a bearer token.** [esp_factory.py](src/lifecycle/esp_factory.py)
  encodes that contract; swapping in Braze/Iterable/Twilio is one factory
  edit, not a rewrite.
- **The cadence stays at 3–4×/week.** The schedule is `0 5 * * *` (daily
  parse window) but the lifecycle team decides whether the campaign is
  "active" today via an Airflow Variable; an empty audience day is a
  valid no-op outcome, not a failure.
- **The ML scoring DAG lives in the same Airflow instance** (same metadata
  DB / same BigQuery project). The freshness check is a `select` against
  the prediction table; with cross-cluster dependencies we'd swap in an
  `ExternalTaskSensor` or a Datadog cross-tenant API check.
- **The reporting table (`reporting.campaign_run_log`) exists already.**
  Its schema is implied by [reporting.py](src/lifecycle/reporting.py); a
  dbt seed could create it but I treated it as production infra outside
  this repo's scope.
- **Sent-log storage is a worker-local volume mounted at `/opt/airflow/state/`.**
  In Compose it's a named volume; in production it must be
  `gs://...sent-logs/` (GCS) or a Postgres table. The current path works
  because Airflow's Local/Sequential executor keeps tasks on one worker.
- **GCP credentials reach the container via `secrets/gcp-sa.json`** and
  Workload Identity in production. No JSON key files in CI.

## Design decisions and tradeoffs

| Decision | Why this | What it costs | Cheaper alternative |
|---|---|---|---|
| Medallion (bronze / silver / gold) | The raw tables need real cleaning (dedup, contact normalization, suppression latest-event). Splitting that out makes the audience SQL focus on business rules. | Three layers of indirection for one mart today. | A single `audience_*.sql` model; fine if no second mart ever appears, but every campaign team eventually needs the same staging. |
| Cosmos to render dbt as Airflow tasks | Per-model retry, per-model observability, automatic test gating between models. | Cosmos is a heavyweight dependency and its mapping behavior changes between minor versions. | A `BashOperator` calling `dbt build`. Loses the per-task granularity but is one line of YAML. |
| Idempotency anchored on `DATE`, not `TIMESTAMP` | Two runs the same calendar day must produce the same audience. With `CURRENT_TIMESTAMP()` the 30-day boundary moves by seconds between runs, breaking idempotency. | Daily-grain only; sub-day reruns are not differentiable. | Pass `run_timestamp` instead — but then the brief's "idempotent on the same day" requirement fails. |
| Fall back to unscored audience when ML is stale | Losing today's send is worse than sending without the model gate. The audience already filters on strong intent signals. | Slight CPM hit when ML is stale. | `ExternalTaskSensor` that waits — but blows the SLA when the ML DAG is degraded. Documented as policy in §Part 4. |
| File-based sent log (one JSON per `campaign_id × run_date`) | Simple, atomic, human-readable, supports the retry-resume contract. | Worker-local; doesn't fan out to multi-worker setups. | Postgres or BigQuery row-per-batch; richer audit trail at the cost of network I/O on the hot path. |
| Per-batch retries today, circuit breaker designed but not wired | Ships a working sender first; the circuit breaker is the *next* iteration when ESP-outage data accumulates. | A rare hard-down ESP burns the SLA budget. Documented in §5.3 with the exact thresholds. | Wire the breaker now; risks over-engineering against a failure mode that may never appear at this volume. |
| Airflow `Variable` for thresholds, not Helm values | Lifecycle team can re-tune `audience_anomaly_multiplier` without a deploy. | Variables are global per Airflow instance; a misconfigured staging value can leak. | A typed config service (Vault, AWS AppConfig); overkill for the current team size. |
| Pure functions in `src/lifecycle/`, no Airflow imports | Unit tests run in 50 ms without an Airflow process. | Two layers of indirection between the DAG and the work. | Lambda-style tasks that import `airflow.*` directly; tests then need the full Airflow stack. |
| Poetry over uv | The brief asks for Poetry. | Slower install than uv. | uv with the same `pyproject.toml`; trivial swap. |
| `Protocol`-based ESP client | The brief pins the *interface*; production and tests both implement it. | A new Python concept for reviewers unfamiliar with `Protocol`. | An abstract base class; same outcome, more boilerplate. |

## How to run locally — quickstart

A condensed version of the longer setup above for review purposes:

```bash
git clone <repo>
cd lifecycle-platform-challenge
cp .env.example .env

mkdir -p secrets
cp /path/to/gcp-sa.json secrets/gcp-sa.json

docker compose up --build -d
docker compose logs -f airflow-scheduler

open http://localhost:8080
```

To run only the unit tests against your local Python (no Docker):

```bash
poetry install
poetry run pytest
```

To exercise the dbt project against a real BigQuery dataset:

```bash
export GCP_PROJECT_ID=lifecycle-marketing-dev
export DBT_DATASET=lifecycle_marketing_dev
export RAW_DATASET=raw_marketplace
poetry run dbt build --project-dir dbt --profiles-dir dbt
```

## What I'd do differently with more time

In rough priority order:

1. **Wire the circuit breaker described in §5.3.** Today the design exists
   in the README and the thresholds are configured; the actual state machine
   in [campaign_sender.py](src/lifecycle/campaign_sender.py) is not yet
   coded. This is the single highest-value next change.
2. **Add per-batch idempotency keys to the ESP request.** The
   `Idempotency-Key: {campaign_id}:{ds}:{batch_index}` header is a five-line
   change in [esp_factory.py](src/lifecycle/esp_factory.py) and turns
   "host died after the HTTP send" from a double-send into a no-op.
3. **Build the `lifecycle.metrics` StatsD wrapper** so the metrics in §5.1
   are actually emitted. The names are stable and documented; the emitter
   is the missing plumbing.
4. **Move the sent log off worker-local disk** to GCS (or a Postgres
   table). This is the blocker for moving from the LocalExecutor to
   CeleryExecutor or Kubernetes pods.
5. **Reconciliation DAG.** A second tiny DAG runs at 06:30 UTC, queries
   the three reconciliation probes from §5.2, and pages on disagreement.
   Today the queries are documented but not scheduled.
6. **Property-based tests for the sender** using `hypothesis` — generate
   random audiences, random failure-injection patterns, assert the sender's
   invariants (no double-send, no false skip, total = sent + failed +
   skipped).
7. **Async ESP send.** At 100 batches/run a sync loop is fine; at 1000+
   batches it's wasted wall-clock time. `httpx.AsyncClient` with a
   bounded semaphore would 5–10× throughput.
8. **End-to-end integration test** with a tiny FastAPI fake ESP that
   replays a recorded failure pattern. Runs in CI on every PR; this is
   the test that would have caught the type of bug that motivates a
   circuit breaker.
9. **dbt model contracts** (`enforced: true`) on the gold mart. Catches
   downstream-breaking schema drift at PR time instead of at run time.
10. **Replace Airflow `Variable` with a typed config object** loaded from
    a versioned YAML in `config/`. Eliminates "someone changed staging in
    the UI three months ago and we just noticed" failure mode.

## Submission notes

- Public GitHub repository: `lifecycle-platform-challenge`.
- AI-fluency log: see [`ai-session/`](ai-session/) — multiple Claude Code
  sessions captured across the work, with my prompts, the model's
  responses, and the decisions I made on top of them.
- Repository link forwarded to the Qualitara recruiter via the original
  WhatsApp/email thread; no PR opened, no zip emailed.
