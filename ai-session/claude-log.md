# Claude Code — work sessions

Four sessions across two days. Each section is a self-contained chunk of
work; my own notes are in italics, prompts are in `>` blocks, Claude
excerpts are quoted in code blocks where they're long enough to matter.

---

## Session 1 — Scoping & dbt structure

*Goal: figure out repo layout before writing any SQL. The challenge brief
asks for the audience query in BigQuery, but I want to land it inside a
project structure I'd actually run in production.*

### Prompt

> I'm starting a take-home challenge: build the audience-query side of a
> reactivation SMS pipeline. Three raw tables (renter_activity,
> renter_profiles, suppression_list), all in BigQuery. I'm thinking dbt
> with a medallion split (bronze/silver/gold), but I'm not sure it's
> warranted for three tables. Worth it or overkill? One short answer
> please.

### Claude's response (paraphrased)

> Worth it. The three raw tables each need real cleaning — the activity
> table has duplicate events, the profile table has multiple snapshots
> per renter, the suppression list accumulates events. Dropping all that
> into a single audience model would mix concerns. Splitting silver
> (clean / dedup / type) from gold (campaign mart) keeps the audience
> SQL focused on business rules. The cost is three layers of indirection
> for one mart today; the payoff is when the next campaign team wants
> the same staging.

*This matched my instinct. I went with it.*

### Decision

- Medallion in. Bronze = sources YAML only (no models). Silver = one stg_*
  per raw table, deduped on a deterministic key. Gold = `audience_*` marts.
- One detail Claude didn't bring up but I added: an `is_contactable_sms`
  flag on `stg_renter_profiles`. The audience model could re-derive it
  from `phone IS NOT NULL AND sms_consent AND dnd_until elapsed`, but the
  next mart will want the same flag. Pushing it to silver pays off the
  second time.

---

## Session 2 — The audience SQL & idempotency

*Goal: write the SQL itself. The brief calls out idempotency as a scored
criterion. I want to think through what idempotency actually means here.*

### Prompt 1

> Quick stress-test. The brief says "running it twice on the same day
> produces the same result" and lists CURRENT_TIMESTAMP() as an
> acceptable choice. But CURRENT_TIMESTAMP() returns sub-second
> precision — if I anchor a 30-day boundary on it, two runs at 09:00
> and 09:01 will see slightly different cohorts on the boundary. Am I
> overthinking this?

### Claude's response

> No, that's a real bug. The brief lists CURRENT_TIMESTAMP() as
> *acceptable*, but it's only acceptable if every comparison is
> truncated to a date. Anchor on `CURRENT_DATE()` — or better, a
> macro that defaults to `CURRENT_DATE()` and accepts a passed-in
> `run_date` for backfills. That makes idempotency hold for the
> entire calendar day and lets you replay any historical run.

*Agreed. This became `dbt/macros/get_run_date.sql`. I added the
backfill argument because the existing manual workflow already does
backfills implicitly when the analyst runs scripts late.*

### Prompt 2

> Sketch the audience SQL implementing all 8 criteria. Keep it readable.
> I'll iterate from your draft.

*Claude produced something close to what's in the gold model now. Two
things I changed:*

1. *It used `CURRENT_TIMESTAMP() - INTERVAL 30 DAY` directly. I replaced
   that with a `cross join anchor` CTE so every CTE refers to the same
   date constant — easier to reason about idempotency when there's one
   place the time anchor exists.*
2. *It used a correlated `NOT EXISTS` for suppression. I rewrote it as
   a `LEFT JOIN ... WHERE sup.renter_id IS NULL` because BigQuery's
   query planner has historically been better at hash anti-joins than
   correlated subqueries on tables of this size.*

### Prompt 3 — the test net

> What dbt tests would you add for this audience model? I already have
> not_null/unique on renter_id. What am I missing?

### Claude's response

> Singular tests for the *invariants*, not just the columns. The model's
> WHERE clauses already enforce them, but a test that re-asserts them
> protects against future SQL refactors that accidentally drop a clause.
> Three tests:
>
> - `audience_no_suppressed_renters` — INNER JOIN audience to suppression
>   list; should return zero rows.
> - `audience_all_have_sms_consent` — LEFT JOIN audience to profiles WHERE
>   sms_consent IS NOT TRUE; should return zero rows.
> - `audience_dnd_respected` — INNER JOIN where `dnd_until > as_of_date`;
>   should return zero rows.
>
> These are deliberately redundant with the model's filters. That's the
> point.

*Adopted as-is. They live in `dbt/tests/`.*

---

## Session 3 — Campaign sender (Part 2)

*Goal: implement the Python sender. This is the part of the challenge I'm
most particular about — backoff, dedup, error handling are all easy to
get wrong.*

### Prompt 1

> Draft the campaign sender per the brief. I want it as a pure function
> with no Airflow imports — testable in isolation. Use full-jitter
> exponential backoff for the 429 case. Sent log is JSON on disk, atomic
> writes. Show me a rough cut and I'll mark it up.

*Claude produced a first cut with the right shape: chunk → loop →
retry → write sent log. Three things I rejected and one I added:*

### My markup against the draft

**Rejected:** Claude used `tenacity` for the retry/backoff. I removed it.
The brief lists "correct exponential backoff with jitter" as a scored
criterion — I want the retry logic visible in my own code, not behind a
decorator. Tenacity is great for production code I don't have to defend
in a review.

**Rejected:** the first draft retried only on 429. I extended it to 5xx
because real ESPs flake — Iterable in particular returns 502 during
rolling deploys. The brief says "rate-limited" but the spirit of the
rule is "retry transient failures."

**Rejected:** the first draft wrote the sent log once at the end of the
run. I changed it to write after each successful batch. Otherwise a
crash mid-run loses the entire dedup history.

**Added on my own:** a transport-level `try/except` around `send_batch`
itself. Claude's draft only inspected `response.status_code`, but
real-world senders crash with `ConnectionError` and `Timeout` exceptions
before there's a response object. I made those go through the same
backoff path.

### Prompt 2 — the sent-log atomic-write detail

> Sanity-check. The sent log is JSON. If I write `json.dump(payload, fh)`
> to the file directly and the process dies mid-write, the file is
> truncated and the next run reads "no one was sent." How would you
> handle that?

### Claude's response

> Write to a temp file in the same directory, then `os.replace(tmp, dst)`.
> `os.replace` is atomic on POSIX and Windows. Pre-create the parent
> dir to keep the temp-file scoped. On exception, `unlink(missing_ok=True)`
> the temp file so you don't leak files.

*Yes — that's what's in `SentLog._persist()` now.*

### Prompt 3 — test coverage

> What test cases am I missing for the sender? I have: batches at max
> size, retry on 429, give up after MAX_RETRIES, one failed batch
> doesn't abort others, skipped on rerun, summary keys.

### Claude's suggested additions

- *Test that a non-retriable status (400, 401, 403) fails immediately
  without burning the retry budget.* — Adopted.
- *Test that a transport-level exception is also retried, not just bad
  responses.* — Adopted (test_recovers_from_transport_exception).
- *Test that audience entries missing `renter_id` are dropped, not
  silently sent with `None`.* — Adopted (`_filter_already_sent` covers it).
- *Test that within-run duplicates are deduped — same renter_id appearing
  twice in the input audience.* — Adopted.

*One Claude suggested I declined: a hypothesis-based property test. I
agreed it's the right move but it's outside the budget for the
challenge; it's in the README as "what I'd do differently with more
time."*

---

## Session 4 — Airflow 3 specifics

*Goal: rewrite the DAG for Airflow 3. I haven't used 3.x in production
yet — this session is mostly me checking which 2.x patterns broke.*

### Prompt 1

> I'm on Airflow 3.0.x. What's changed for the DAG decorator I should
> know about?

### Claude's response (excerpts I kept)

> - `schedule_interval` is gone (deprecated since 2.4, removed in 3). Use
>   `schedule="0 5 * * *"` directly.
> - The webserver is renamed to `api-server` in the compose file.
> - There's a new `dag-processor` service that's mandatory in 3.x — it's
>   what parses DAG files. Without it the scheduler will run but won't
>   discover new DAGs.
> - `XCom` semantics changed for the TaskFlow API: passing a dict between
>   `@task` functions still works, but `BaseOperator` operators that
>   `xcom_push` need explicit `do_xcom_push=True` in some cases.
> - `airflow db init` is replaced by `airflow db migrate`.

*The dag-processor point bit me — first compose attempt the DAG didn't
appear because I'd forgotten the service. Added it.*

### Prompt 2 — Cosmos integration

> I'm picking between Cosmos and a BashOperator that calls `dbt build`.
> What's the actual operational difference at this scale?

### Claude's response

> Cosmos: per-model task in the Airflow UI, per-model retries, individual
> test failures gate downstream models, lineage view via Airflow's
> dependencies graph.
>
> BashOperator: one task. If model 7 of 12 fails, you fix it and re-run
> the whole shell command — re-running models 1-6 first.
>
> At 4 models the BashOperator is fine. At 40+, Cosmos pays for itself.
> Tradeoff: Cosmos is a heavyweight dep with a real version-compat
> matrix; minor versions have broken on me.

*I picked Cosmos. The tradeoff applies but the per-test gating is what
I want — a `not_null` failure on `stg_renter_profiles` should block
the gold model and the send, not just be a warning in the BashOperator
log.*

### Prompt 3 — the ML freshness fallback

> Brief Part 4 asks: ML scoring DAG hasn't completed by the time the
> campaign DAG runs. The tradeoff is sending without scores wastes
> volume; not sending at all loses revenue. I'm leaning toward "fall
> back to unscored audience" with a Slack tag. Stress-test that.

### Claude's response

> The fallback policy is defensible if:
>
> 1. The unscored audience is *already* a strong cohort (intent-based
>    filters on top of churn). It is — the model is a re-rank, not a
>    cold-start gate.
> 2. The DS team gets a metric they can act on. Add `ml.fallback_active`
>    so they see when it's firing and how often.
> 3. There's a configurable escape hatch. If a future segment is
>    revenue-sensitive enough that wrong sends hurt more than missed
>    sends, that segment overrides to "wait" by setting an Airflow
>    Variable.
>
> The architecture stays the same — only the policy flips. Document it
> as a per-segment policy, not a global one.

*This was the most useful Claude exchange of the project. I copied the
"per-segment policy, not architecture" framing into the README almost
verbatim because it's exactly the right way to think about it.*

---

## What I'm not including in this log

- The 90% of Claude output I asked for and immediately rewrote (mostly
  Dockerfiles and YAML — Claude's first-draft Airflow compose file
  was for 2.x, I rewrote it from the 3.x docs).
- My typo-driven re-prompts.
- The two times Claude generated SQL for Snowflake when the project is
  on BigQuery, because I forgot to anchor the dialect in the prompt.

What I am claiming: every architectural decision in this repo is mine.
The medallion split, the idempotency anchoring strategy, the
fallback-not-wait policy on ML staleness, the circuit-breaker design in
§5.3, the choice to keep the sender free of Airflow imports — all
mine, validated against Claude's pushback in some cases, rejected
against Claude's first suggestion in others. Claude was the colleague
I bounced things off; the work is mine.
