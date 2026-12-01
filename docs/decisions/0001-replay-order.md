# 0001: Replay order for the transaction event producer
Date: 2026-12-01 · Status: accepted

## Context
Day files are shuffled (~50% out of order) and ~4% of events have event_ts 1–2 days after the file's business date.

## Decision
Merge all day files and sort globally by event_ts; add seeded jitter to ~2% of events (a few minutes); insert malformed lines at seeded random positions within their day; keep exact duplicates; pace by message rate; key = account_id (None if unparseable).

## Alternatives rejected
- File order: unrealistic ~24 h disorder.
- Sort within each file: the watermark jumps ahead to day+2, then the next day's events are dropped as late.

## Consequences
Streaming sees realistic, mostly ordered data; Gold must handle late-by-business-date updates.