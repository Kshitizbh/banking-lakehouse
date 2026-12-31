# Banking Lakehouse: Real-Time Transaction Lakehouse and Fraud Monitoring

A local, Dockerised data platform for a fictional digital bank. Daily bank files, live payment events and core-banking records flow through a **landing → Bronze → Silver → Gold** lakehouse, with data-quality checks, audit trails and dashboards.

The project is built **stage by stage**: each stage adds only the containers it needs and is finished only when it has evidence (tests, command output, row counts).

>  Status: **Stage 3 complete**  (Postgres core banking)..

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        F[Daily CSV files<br/>transactions, balances, settlements]
        J[JSONL payment events]
        P[(Postgres core_banking<br/>customers, accounts)]
    end

    F -- "Stage 1 ✅<br/>extract_files.py" --> L[(SeaweedFS<br/>landing bucket)]
    J -- "Stage 2 ✅<br/>replay producer" --> K[[Redpanda topic<br/>banking.transactions.raw]]
    P -. "Stage 3 (planned)<br/>incremental extract" .-> L

    L -. planned .-> B[Iceberg Bronze]
    K -. planned .-> B
    B -. planned .-> S[Silver<br/>Spark]
    S -. planned .-> G[Gold<br/>dbt on Trino]
    G -. planned .-> D[Streamlit dashboard]
```

### Three "doors" into the platform

| Door | Source | Real-world origin | Lands in | Stage |
|---|---|---|---|---|
| File drop | `transactions`, `balances`, `settlements` daily CSVs + manifest | End-of-day files from the bank and clearing house | `s3://landing/source=<name>/ingestion_date=YYYY-MM-DD/` | 1 ✅ |
| Kafka | `transaction_events` + `malformed_events` JSONL | Live payment events | topic `banking.transactions.raw` | 2 🚧 |
| Database | `customers`, `accounts`, reference tables | Core-banking OLTP system (Postgres) | `s3://landing/source=core_<name>/…` | 3 |

---

## Tech stack (current)

| Area | Tool | Version |
|---|---|---|
| Language | Python | 3.12 |
| Packaging | uv (`pyproject.toml` + `uv.lock`) | latest |
| Object storage | SeaweedFS (S3-compatible), `weed mini` | 4.52 |
| S3 client | boto3 (path-style addressing) | from `uv.lock` |
| Testing | pytest + moto (fake S3) | from `uv.lock` |
| Containers | Docker Compose | — |
| Streaming broker | Redpanda (Kafka API) | v26.3.1 |
| Kafka client | confluent-kafka | 2.16.2 |
| Source database | PostgreSQL | 18.7 |
| Postgres driver | psycopg | 3 |
| Table format | Apache Iceberg | 1.12.0 |
| Iceberg catalog | iceberg-rest-fixture | 1.10.1 |
| Processing | Apache Spark | 4.1.4 |

Planned: Redpanda (Kafka API), Postgres, Apache Iceberg, Spark, dbt + Trino, Airflow, Streamlit.

---

## Repository layout

```
banking-lakehouse/
├── docker-compose.yml          # grows one service per stage (now: seaweedfs)
├── pyproject.toml / uv.lock    # dependencies, pinned
├── .env.example                # all settings, no secrets (copy to .env)
├── src/
│   ├── common/log_config.py    # one shared logging setup
│   ├── ingestion/extract_files.py   # Stage 1: file-drop ingestion
│   ├── producers/transaction_replay.py   # Stage 2: replay events into Redpanda (in progress)
├── tests/unit/
│   ├── test_extract_files.py   # 8 unit tests (fake S3 via moto)
│   ├── test_transaction_replay.py
├── docs/journal/               # day-by-day learning log + interview Q&A
└── data/                       # source dataset (git-ignored)
└── docker
    ├── postgres/init
    ├── spark
```

---

## Quick start

**Requirements:** Docker, [uv](https://docs.astral.sh/uv/), WSL2/Linux or macOS.

```bash
git clone https://github.com/Kshitizbh/banking-lakehouse.git
cd banking-lakehouse
cp .env.example .env              # then fill in S3_SECRET_KEY
uv sync                           # create .venv and install dependencies
# put the dataset in ./data (see "Dataset" below)

docker compose up -d              # start SeaweedFS
docker compose exec redpanda rpk topic create banking.transactions.raw -p 3 -r 1   # first time only
uv run pytest -v                  # run unit tests (no Docker needed)
PYTHONPATH=src uv run python -m ingestion.extract_files   # land the daily files
```

- S3 API: `http://localhost:8333`
- SeaweedFS admin UI: `http://localhost:12535` (bound to localhost only)
- Kafka API: `localhost:19092` (containers use `redpanda:9092`)

- PYTHONPATH=src uv run python -m producers.transaction_replay   # replay events into Redpanda (run once per empty topic)
---

## Stage 1: file-drop ingestion (how it works)

For every CSV in `data/batch/{transactions,balances,settlements}/`:

1. **Listed?** The file must appear in the sender's manifest (`source_manifest.csv`); Windows `\` paths are normalised to `/`.
2. **Size matches?** A cheap check first.
3. **SHA-256 matches?** Proves the file arrived complete and unchanged.
4. **Already ingested?** Looks for a marker `_ingested/<sha256>.json`. If found, the file is skipped.
5. **Upload unchanged** to `source=<name>/ingestion_date=<run date>/<file>`, **then** write the marker.
6. Log one line per decision and a summary; exit code `1` if any file was rejected.

### Design decisions

| Decision | Why |
|---|---|
| Landing stores files **byte-for-byte unchanged** | If cleaning has a bug, we can always rebuild from the original |
| `ingestion_date` = **run date**, taken once per run | Records when data arrived; a run crossing midnight stays in one partition |
| Hive-style keys (`source=…/ingestion_date=…`) | Spark and Trino read them as partition columns |
| Duplicate check by **SHA-256 content**, not file name or date | Re-sent identical files are skipped; corrected files with the same name are picked up |
| Markers under **`_ingested/`** | Query engines ignore paths starting with `_` |
| **File first, marker second** | A crash causes at worst a duplicate upload (at-least-once), never silent data loss |
| Exit code `1` on rejection | The orchestrator (Airflow) marks the task failed and alerts |

### Evidence

| Check | Result |
|---|---|
| Unit tests | 8 passed |
| First run | `uploaded=90 skipped=0 rejected=0` (≈3 s) |
| Second run | `uploaded=0 skipped=90 rejected=0`: idempotent |
| Bucket contents | 90 data files + 90 markers |

---
## Stage 2: streaming replay into Redpanda (how it works)

`src/producers/transaction_replay.py` replays the recorded payment events into the topic `banking.transactions.raw`, as if the bank's payment system were sending them live.

```bash
PYTHONPATH=src uv run python -m producers.transaction_replay   # run once per empty topic
```

### Steps
1. **Load** all 30 `transaction_events_*.jsonl` files (202,411 events), keeping each original line unchanged.
2. **Load** the 30 `malformed_events_*.jsonl` files (90 bad lines).
3. **Build the playlist:** every line gets an arrival time.
   - Good events: their `event_ts`, plus a seeded random delay of up to 5 minutes for ~2% of them (network jitter).
   - Malformed lines: a seeded random time within their file's day.
   - Everything is sorted by arrival time → 202,501 lines in send order.
4. **Send** each line with key = `account_id` (or no key if the line can't be parsed), at a paced rate (default 2,000 messages/second), counting confirmed deliveries.
5. **Exit** `0` only if every line was delivered and none failed.

### Design decisions

| Decision | Why |
|---|---|
| Global sort by `event_ts` across all files | Day files are shuffled (~50% out of order) and ~4% of events are emitted 1–2 days after their business date; sorting per file would push the watermark ahead and drop the next day as "late" (decision record `docs/decisions/0001-replay-order.md`) |
| Seeded jitter on ~2% of events (≤ 5 min) | Realistic event-time disorder for Spark's watermark to handle |
| Malformed lines kept, at seeded random times within their day | Real sources send bad data; the pipeline must catch it (dead-letter queue) |
| Exact duplicates kept | Real sources send duplicates; Silver dedupes on `event_id` |
| Original line sent unchanged | `json.dumps` would rewrite the data (spacing, `20.60` → `20.6`); downstream needs the exact bytes |
| Key = `account_id` | Same key → same partition → events for one account stay in order for fraud rules |
| `acks=all` + `enable.idempotence=True` | Confirmed only once safely stored; network retries can't create duplicates |
| Fixed random seed | Every replay is identical, so tests and runs are reproducible |

### Evidence

| Check | Result |
|---|---|
| Unit tests (fake producer, no Docker) | 21 passed |
| Producer run | `sent=202501 delivered=202501 failed=0`, 101.3 s, exit 0 |
| Redpanda high-watermarks (3 partitions) | 67,044 + 68,208 + 67,249 = **202,501** |
| Independent consumer read-back | total **202,501**, keyless **90** |

⚠️ The replay isn't idempotent across runs: running it twice doubles the topic. To start fresh:
```bash
docker compose exec redpanda rpk topic delete banking.transactions.raw
docker compose exec redpanda rpk topic create banking.transactions.raw -p 3 -r 1
```

---

## Stage 3: core-banking extract from Postgres (how it works)

`src/ingestion/extract_core_banking.py` reads the bank's live database (Postgres `core_banking`) and lands CSVs in `s3://landing`.

```bash
PYTHONPATH=src uv run python -m ingestion.extract_core_banking
```

| Tables | Mode | Lands at |
|---|---|---|
| branches, merchant_categories, transaction_types | **full** every run (tiny, rarely change) | `source=ref_<table>/ingestion_date=…/<table>.csv`: one snapshot per day, overwritten on same-day reruns |
| customers, accounts | **incremental** (only changed rows) | `source=core_<table>/ingestion_date=…/<table>_<run_id>.csv`: one file per run that found changes |

### Incremental extraction with a settle lag
```
already extracted        ← this run →           too fresh, wait
──────────────|══════════════════════════|──────────────▶ time
          watermark              cutoff = DB now() − lag
```
- `updated_at` is set by a Postgres trigger on every UPDATE and indexed.
- Each run reads `watermark < updated_at <= cutoff`, with values passed as SQL parameters (never string-formatted).
- Rows newer than the lag (default 5 min) wait for the next run, so changes that were still being committed aren't missed.
- The cutoff becomes the new watermark (`_state/core_<table>.json`), saved **only after** the data is landed.

### Evidence
| Run | customers | accounts |
|---|---|---|
| first run | 5,000 | 8,000 |
| no changes | 0 | 0 |
| right after an UPDATE | 0 (too fresh) | 0 |
| after the lag | 1 | 1 |

Unit tests: 28 passed (moto for S3, monkeypatch for the database).

## Dataset

A synthetic banking dataset (30 days, January 2026), kept out of Git in `data/`:

```
data/
├── batch/        accounts, customers (snapshots); balances, settlements, transactions (30 daily CSVs each)
├── manifests/    source_manifest.csv (path, size, sha256 for every file)
├── reference/    branches, merchant_categories, transaction_types
└── streaming/    transaction_events_*.jsonl, malformed_events_*.jsonl (30 each)
```

---

## Roadmap

- [x] **Stage 0**: project setup (uv, `.env`, `.gitignore`, Git)
- [x] **Stage 1**: file-drop ingestion → SeaweedFS landing (tag `stage-1`)
- [x] **Stage 2**: Redpanda + JSONL replay producer → `banking.transactions.raw` (tag `stage-2`)
- [x] **Stage 3**: Postgres `core_banking` + full and incremental (watermark) extract (tag `stage-3`)
- [ ] Iceberg Bronze tables (batch + streaming)
- [ ] Silver: cleaning, dedupe, SCD2, DLQ, watermarks
- [ ] Gold: dbt on Trino (star schema, reconciliation)
- [ ] Streamlit dashboard, Airflow orchestration, CI

---

## Learning log

Day-by-day notes, problems and fixes, plus interview questions and answers, live in [`docs/journal/`](docs/journal/). The full question bank is in [`docs/interview-questions.md`](docs/interview-questions.md).
