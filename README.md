# Football Analytics Platform

End-to-end data engineering project:
StatsBomb open data + football-data.org API -> AWS S3 (Bronze) -> PySpark (Silver/Gold)
-> PostgreSQL -> Streamlit web app. Orchestrated with Airflow, containerized with Docker.

## Architecture
```
StatsBomb (GitHub JSON) + football-data.org (REST API)
        |  Python extractors (retries, idempotent, partitioned by ingest date)
        v
   Bronze: raw JSON  -- local + AWS S3
        |  PySpark (typed schemas, flattening, dedup)
        v
   Silver: matches, events, shots, passes, lineups  (Parquet)
        |  PySpark (aggregations)
        v
   Gold: team_match_stats, team_summary, player_summary, shot_map  (Parquet)
        |  data quality checks (errors stop the run)
        v
   PostgreSQL (schema gold)  -> Streamlit app
        ^
   Airflow DAG (daily): extract -> silver -> gold -> quality checks -> load
```

## Status
- [x] Day 1: Docker + Postgres, Bronze extraction, AWS S3 upload
- [x] Day 2: PySpark Silver/Gold + data quality checks
- [x] Day 3: Load Gold into Postgres, Airflow DAG
- [ ] Day 4: Streamlit app (public link), final README

## Run step by step
```bash
cp .env.example .env                       # edit password / keys
docker compose up -d postgres

# Bronze
docker compose run --rm extractor python statsbomb.py
docker compose run --rm extractor python footballdata.py      # needs FOOTBALL_DATA_API_KEY
docker compose run --rm extractor python sync_to_cloud.py     # needs AWS_* variables

# Silver, Gold, quality checks
docker compose run --rm spark python silver.py
docker compose run --rm spark python gold.py
docker compose run --rm spark python quality_checks.py

# Warehouse
docker compose run --rm warehouse python load_gold.py
```

## Run with Airflow
```bash
docker compose build airflow-init
docker compose up -d airflow-webserver airflow-scheduler
# UI: http://localhost:8080  (local dev login: admin / admin)
```
Open the `football_pipeline` DAG, unpause it and trigger a run.

## Design notes
- Loads are idempotent: extractors skip existing files, Spark jobs overwrite, Postgres loads TRUNCATE + INSERT in one transaction.
- Penalty shoot-out shots are excluded from shot and xG stats.
- Quality checks separate errors (stop the pipeline) from warnings (e.g. own goals vs shot goals).

## Data sources and attribution
- Historical event data: StatsBomb Open Data (https://github.com/hudl/open-data). Credit StatsBomb when publishing.
- Current season data: football-data.org (free tier, personal/educational use).
