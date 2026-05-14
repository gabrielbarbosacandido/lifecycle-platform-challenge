# Decisions I made against Claude's first suggestion

A short list, useful as a counterweight to the longer session log. Each
entry is a place where Claude's first cut was reasonable but I went a
different way, with the reasoning.

## 1. Backoff: hand-rolled, not `tenacity`

**Claude proposed:** wrap `_send_with_retry` in a `tenacity.retry`
decorator.

**I went:** explicit loop with `_backoff_delay()`.

**Why:** the brief lists "correct exponential backoff with jitter" as a
scored criterion. A reviewer needs to read my code and see *that* I
implemented it correctly, not trust that `tenacity` did. In production
code I'd use the library; in a take-home where the algorithm is the
asked-for artifact, hiding it behind a decorator hides the work.

## 2. Retry on 5xx, not just 429

**Claude proposed:** retry only on 429 because "the brief specifies
429."

**I went:** retry on `{429, 500, 502, 503, 504}`.

**Why:** the brief says "rate-limited," but in the wild, ESPs return
502 during deploys and 503 under load. Treating those as permanent
failures would mean a routine ESP rolling deploy nukes the day's send.
The spirit of the rule is "retry transient failures."

## 3. Sent log written per-batch, not per-run

**Claude proposed:** accumulate sent IDs in memory, write the JSON
once at the end.

**I went:** `sent_log.add(...)` after each successful batch.

**Why:** the once-at-end pattern loses the entire dedup history if
the process dies mid-run. The cost of writing per-batch is one disk
fsync per 100 sends — negligible at this volume.

## 4. Suppression filter as `LEFT JOIN ... IS NULL`, not `NOT EXISTS`

**Claude proposed:** `WHERE NOT EXISTS (SELECT 1 FROM suppression_list ...)`.

**I went:** `LEFT JOIN suppression_list sup ... WHERE sup.renter_id IS NULL`.

**Why:** functionally equivalent on BigQuery, but the planner has a
clearer time recognizing the hash anti-join pattern. With suppression
lists in the millions of rows this matters; today it doesn't, but the
SQL idiom doesn't care which scale we're at.

## 5. Single time-anchor CTE, not inline `CURRENT_DATE()`

**Claude proposed:** scatter `CURRENT_DATE() - INTERVAL 30 DAY` across
the CTEs.

**I went:** `with anchor as (select get_run_date() as as_of_date)` and
`cross join anchor` in every CTE that needs it.

**Why:** when the time anchor exists in exactly one place, "is this
query idempotent?" is a question I can answer by reading one line. When
it's scattered, it's a question I can answer by reading the whole file.
The macro-via-CTE approach also makes the backfill `--vars run_date=...`
override propagate to every CTE automatically.

## 6. Fall back to unscored on ML stale, not skip

**Claude proposed:** an `ExternalTaskSensor` against the ML DAG that
times out and fails the run.

**I went:** a freshness check that returns a decision; on stale, run
the DAG without ML gating and tag the Slack summary.

**Why:** the brief frames this as a business tradeoff: missed sends
lose revenue, mis-targeted sends waste volume. The unscored audience
is already a strong cohort (churned + recent-search intent), so a
mis-targeted send isn't catastrophic. A skipped day is. Documented as
**policy, not architecture** so the team can flip it per segment by
adding an Airflow Variable, without touching the DAG.

## 7. Pure-Python sender with no Airflow imports

**Claude proposed:** a sender that took an Airflow context dict and
pulled config from XCom.

**I went:** `execute_campaign_send(campaign_id, audience, esp_client,
sent_log_path)` — pure Python, the DAG calls it inside a `@task`.

**Why:** the test suite for the sender runs in 50 ms with a fake ESP
client. If the function lived inside the DAG, the test would need to
spin up an Airflow context, mock task instances, and parse a DagBag.
This is the difference between a fast, focused unit test and a slow,
flaky pseudo-integration test.
