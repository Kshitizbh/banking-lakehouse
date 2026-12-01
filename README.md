# Banking Lakehouse: Real-Time Transaction Lakehouse and Fraud Monitoring

A local, Dockerised data platform for a fictional digital bank. Daily bank files, live payment events and core-banking records flow through a **landing → Bronze → Silver → Gold** lakehouse, with data-quality checks, audit trails and dashboards.

The project is built **stage by stage**: each stage adds only the containers it needs and is finished only when it has evidence (tests, command output, row counts).

> Status: **Stage 1 complete** (file-drop ingestion). Stage 2 (streaming) in progress.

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
    J -- "Stage 2 🚧<br/>replay producer" --> K[[Redpanda topic<br/>banking.transactions.raw]]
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
- [ ] **Stage 2**: Redpanda + JSONL replay producer → `banking.transactions.raw` (2a broker + topic ✅, 2b producer 🚧) 
- [ ] **Stage 3**: Postgres `core_banking` + incremental (watermark) extract
- [ ] Iceberg Bronze tables (batch + streaming)
- [ ] Silver: cleaning, dedupe, SCD2, DLQ, watermarks
- [ ] Gold: dbt on Trino (star schema, reconciliation)
- [ ] Streamlit dashboard, Airflow orchestration, CI

---

## Learning log

Day-by-day notes, problems and fixes, plus interview questions and answers, live in [`docs/journal/`](docs/journal/). The full question bank is in [`docs/interview-questions.md`](docs/interview-questions.md).
