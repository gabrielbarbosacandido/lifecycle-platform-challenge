# AI session log

This directory captures how I used Claude Code while building the lifecycle
platform challenge. It's not a verbatim transcript dump — Claude's raw
output is verbose and most of it was scaffolding I rewrote anyway. What I've
kept here are the moments that mattered:

- Decisions I asked Claude to **stress-test** before committing to them.
- Drafts I asked Claude to **generate**, plus what I changed after reading them.
- A few **dead ends** where Claude proposed something I rejected, with the
  reasoning that made me reject it.

The goal is to show how I treated Claude as a senior pair-programmer:
useful for boilerplate, sanity-checks, and unfamiliar APIs, but not a
substitute for owning the design.

## Files

- [claude-log.md](claude-log.md) — chronological log of the four work
  sessions, with my prompts, Claude's responses (excerpts), and the
  decisions I made on top of them.
- [decisions.md](decisions.md) — short list of the architectural calls I
  made *against* Claude's first suggestion, with the reasoning.
- [prompts-that-worked.md](prompts-that-worked.md) — pattern notes on
  prompt shapes that produced useful output, kept as a reference for
  future projects.

## How to read this

If you want the headline: I made the architectural decisions
(medallion split, Cosmos over BashOperator, fall-back-on-stale-ML, file-based
sent log). I used Claude to scaffold boilerplate (Dockerfile, schema YAML,
test stubs), to remember API specifics (Airflow 3 import paths, BigQuery
date-arithmetic semantics), and as an extra reviewer on the tricky parts
(the idempotency anchoring discussion, the circuit-breaker design).
