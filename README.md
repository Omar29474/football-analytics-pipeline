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
        |  data quality checks (fail the run on errors)
        v
   PostgreSQL -> Streamlit app
```

## Status
- [x] Day 1: Docker + Postgres, Bronze extraction (StatsBomb history + football-data.org), AWS S3 upload
- [x] Day 2: PySpark Silver/Gold + data quality checks
- [ ] Day 3: Airflow DAG, load Gold to Postgres
- [ ] Day 4: Streamlit app (public link), final README

## Run
```bash
cp .env.example .env                       # edit password / keys
docker compose up -d postgres

# Bronze
docker compose run --rm extractor python statsbomb.py
docker compose run --rm extractor python footballdata.py      # needs FOOTBALL_DATA_API_KEY
docker compose run --rm extractor python sync_to_cloud.py     # needs AWS_* variables

# Silver, Gold, quality checks
docker compose build spark
docker compose run --rm spark python silver.py
docker compose run --rm spark python gold.py
docker compose run --rm spark python quality_checks.py
```

## Data sources and attribution
- Historical event data: StatsBomb Open Data (https://github.com/hudl/open-data). Credit StatsBomb when publishing.
- Current season data: football-data.org (free tier, personal/educational use).
