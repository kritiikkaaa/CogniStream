# Week 2 Write-up — CogniStream

**Planned period:** 20–26 December 2026

**Intern:** Kritika, Data Associate L1 Intern

**Project:** CogniStream — Developer Flow-State & Cognitive Load Analytics

**Evidence collected:** 24 December 2026, Asia/Kolkata; prepared early at the
user's request for the Day 14 checkpoint scheduled for 26 December.

## Objective

Build the foundation for storing, cleaning and validating synthetic developer
events; add supporting dashboard metrics; and prepare the pipeline and evidence
needed for the mid-project review.

## Work completed

- Added a pinned local ClickHouse Compose configuration, connection checker and
  unified event-table DDL. The schema design uses UTC millisecond timestamps,
  monthly partitions and a team/developer/timestamp ordering strategy.
- Implemented Polars normalization of the four source envelopes, safe
  source-specific metadata selection, timestamp conversion and deterministic
  event-ID deduplication.
- Added quality validation, redacted rejected-record manifests, and a loader
  that checks existing event IDs and uses stable insert-batch tokens for
  single-writer retry handling.
- Added supporting SQL and Polars metrics and React/Tremor cards for a
  deterministic synthetic snapshot. The snapshot contains 13 validated events,
  including two commits and 1.75 hours of synthetic IDE coding activity.
- Connected the existing transformation, validation and loading boundaries to
  the Airflow DAG, followed by a baseline query-timing task. The raw envelopes
  remain separate from normalized records.
- Prepared the [mid-review evidence checklist](../MID_REVIEW.md), reviewed
  Week 1–2 traceability and documented outstanding verification.

## Verification and results

On 24 December, the complete Python suite passed **111 tests**; frontend tests
passed **8 tests**, TypeScript checking passed, and the production build
succeeded. Both service Compose configurations rendered using `.env.example`.
The repeat-run test used an in-memory simulated loader and reported 13 already
existing events and zero new submissions on its second run. Query timing was
tested using a mock response and clock, not a live database.

## Limitations and next steps

Docker's daemon was unavailable and the local `.env` was absent. As a result,
the Airflow image/DAG, ClickHouse schema and load, live retry behavior and SQL
latency remain unverified. The frontend uses a static synthetic snapshot. The
production build warned of a 997.44 kB minified JavaScript chunk; optimization
is scheduled later. The original assignment PDFs were unavailable for rereading
on the review date; the review relied on prior documented requirements.

Local Git history shows commits on 12 distinct author-date days from 13–24
December, but the internship portal determines whether each commit qualifies;
its current count and write-up submissions have not been verified. This
write-up is prepared in the repository, not confirmed as submitted.

The next development task is to define flow-block boundaries, interruption
categories, idle thresholds and context-switch rules. Flow state and cognitive
load will be described only as behavioral proxies; commit and ticket counts are
supporting context rather than productivity measures.
