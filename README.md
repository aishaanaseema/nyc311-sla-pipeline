# NYC 311 SLA Breach Pipeline

An end-to-end pipeline that ingests NYC 311 service requests daily, models them into a
star schema in SQL Server, predicts which open requests will miss their resolution SLA,
and serves the results to a Power BI dashboard.

**Business question:** which service requests will breach their SLA, and which
agency / complaint-type / borough combinations are structurally failing?

---

## Architecture

```
Socrata API (erm2-nwe9)
        |
        v
  src/ingest.py  --incremental on created_date watermark
        |
        v
  raw.service_requests   (landing, typed, idempotent MERGE)
        |
        v
  stg.* views            (cleaning, dedupe, SLA label)
        |
        v
  dw.fact_request + dw.dim_*   (star schema)
        |
        +--> src/features.py --> model training (LogReg baseline -> XGBoost)
        |                              |
        |                              v
        |                        dw.request_scores
        v                              |
  Power BI (live SQL Server connection) <
```

Orchestration: `src/run_daily.py`, scheduled via Prefect or Windows Task Scheduler.
Every run writes a row to `ops.pipeline_run` and `ops.watermark`.

---

## Repo layout

| Path | What's in it |
|---|---|
| `src/config.py` | Loads `.env` + `config.yaml`, single source of settings |
| `src/db.py` | SQL Server connection + bulk-insert helpers |
| `src/ingest.py` | Socrata pull, pagination, retries, watermark, MERGE |
| `src/features.py` | Feature engineering off the star schema |
| `src/train.py` | Baseline + XGBoost, time-based split, calibration |
| `src/score.py` | Scores open requests, writes `dw.request_scores` |
| `src/run_daily.py` | Orchestrates ingest -> transform -> score |
| `sql/00_schema.sql` | Schemas, ops tables, watermark |
| `sql/01_raw.sql` | `raw.service_requests` + staging table + MERGE proc |
| `sql/02_star.sql` | Dimensions, fact, SLA label logic |
| `sql/03_analysis.sql` | Exploratory queries used in the write-up |
| `dashboard/` | `.pbix` + screenshots |
| `docs/` | Data dictionary, architecture diagram, recommendations memo |

---

## Setup

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows
pip install -r requirements.txt
copy .env.example .env          # fill in SQL Server + Socrata app token
```

Run the DDL in order:

```
sqlcmd -S localhost -d NYC311 -i sql\00_schema.sql
sqlcmd -S localhost -d NYC311 -i sql\01_raw.sql
sqlcmd -S localhost -d NYC311 -i sql\02_star.sql
```

Backfill, then run daily:

```bash
python -m src.ingest --since 2024-01-01 --backfill
python -m src.run_daily
```

---

## Design decisions worth defending in an interview

- **Incremental, not truncate-and-reload.** The watermark is on `created_date` with a
  lookback window, because 311 records get updated after creation (a request created
  Monday can close Thursday). The lookback re-pulls recently-created rows so closures
  land. MERGE on `unique_key` keeps it idempotent — rerunning a failed day is safe.
- **Time-based train/test split.** A random split leaks future backlog conditions into
  the training set and inflates AUC. Split on `created_date`.
- **`precision@k`, not accuracy.** An ops team can only chase the top N tickets a day,
  so the metric mirrors how the model would actually be used.
- **Open backlog at intake** is the strongest non-obvious feature: how loaded the
  handling agency already was the moment the request came in.
