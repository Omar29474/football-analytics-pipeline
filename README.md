# Football Analytics Platform

An end-to-end data engineering project built on FIFA World Cup 2022 event data
(StatsBomb Open Data, 64 matches, ~235k events) plus a live-season API source.

**Live demo:** [omar-football-analytics.streamlit.app](https://omar-football-analytics.streamlit.app/)

## Architecture
```mermaid
flowchart LR
    A[StatsBomb open data<br/>JSON on GitHub] --> E[Python extractors<br/>retries, idempotent]
    B[football-data.org<br/>REST API] --> E
    E --> S3[(AWS S3<br/>Bronze, raw JSON)]
    E --> L[(Local Bronze)]
    L --> SP[PySpark]
    SP --> SV[Silver<br/>matches, events, shots, passes, lineups]
    SV --> G[Gold<br/>team, player, shot-map tables]
    G --> Q{Data quality checks}
    Q -->|pass| PG[(PostgreSQL<br/>schema gold)]
    PG --> APP[Streamlit app]
    AF[[Airflow DAG<br/>daily]] -.orchestrates.-> E
    AF -.-> SP
    AF -.-> Q
    AF -.-> PG
```

## What it demonstrates
- **Ingestion:** paginated REST extraction with retries, idempotent re-runs, ingest-date partitioning, upload to AWS S3.
- **Transformation:** PySpark medallion architecture (Bronze / Silver / Gold) with explicit schemas, flattening and deduplication.
- **Data quality:** 10 automated checks (unique keys, xG range, pitch coordinates, reconciliation) that stop the pipeline on errors.
- **Orchestration:** Airflow DAG with scheduling, retries and task dependencies.
- **Serving:** idempotent PostgreSQL load (TRUNCATE + INSERT in one transaction) and a Streamlit dashboard.
- **Packaging:** everything runs with Docker Compose.

## Run locally
```bash
cp .env.example .env                       # edit password / keys
docker compose up -d postgres

# Bronze
docker compose run --rm extractor python statsbomb.py
docker compose run --rm extractor python footballdata.py      # needs FOOTBALL_DATA_API_KEY
docker compose run --rm extractor python sync_to_cloud.py     # needs AWS_* variables

# Silver, Gold, quality checks, warehouse
docker compose run --rm spark python silver.py
docker compose run --rm spark python gold.py
docker compose run --rm spark python quality_checks.py
docker compose run --rm warehouse python load_gold.py

# Dashboard: http://localhost:8501
docker compose up -d app
```

### Airflow (runs the whole pipeline daily)
```bash
docker compose up airflow-init
docker compose up -d airflow-webserver airflow-scheduler
# UI: http://localhost:8080 (local dev login: admin / admin)
```

### Public app snapshot
The deployed app reads small Parquet snapshots from `app/snapshot/` (no database needed):
```bash
docker compose run --rm warehouse python export_snapshot.py
```

## Project structure
```
extractor/   Bronze extractors (StatsBomb, football-data.org, S3 sync)
spark/       Silver, Gold and quality-check jobs (PySpark)
warehouse/   PostgreSQL schema, loader, snapshot export
airflow/     Dockerfile and the football_pipeline DAG
app/         Streamlit dashboard
```

## Lessons learned
- Containers running as different users (root vs Airflow) share the same folders: output permissions must be handled explicitly.
- Compose service names only resolve on the same network: a stale container had to be recreated.
- Own goals explain the small gap between official scores and goals from shot events, so that check is a warning, not an error.

## Data sources and attribution
- Event data: [StatsBomb Open Data](https://github.com/hudl/open-data). Credit StatsBomb when publishing.
- Current season data: football-data.org (free tier, personal/educational use).

## Screenshots

![Overview](docs/overview.png)

![Shot map](docs/shot_map.png)
