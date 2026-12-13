# Football Analytics Platform

End-to-end data engineering project:
StatsBomb open data + football-data.org API -> Azure Blob (Bronze) -> PySpark (Silver/Gold)
-> PostgreSQL -> Streamlit web app. Orchestrated with Airflow, containerized with Docker.

## Status
- [x] Day 1: Docker + Postgres, Bronze extraction (StatsBomb history + football-data.org daily), Azure upload
- [ ] Day 2: PySpark Silver/Gold (matches, shots/xG, team and player stats)
- [ ] Day 3: Airflow DAG, data quality checks, load to Postgres
- [ ] Day 4: Streamlit app (public link), architecture diagram, final README

## Run (Day 1)
```bash
cp .env.example .env          # edit the password and keys
docker compose up -d postgres
docker compose build extractor
docker compose run --rm extractor python statsbomb.py --list
docker compose run --rm extractor python statsbomb.py
docker compose run --rm extractor python footballdata.py
```

## Data sources and attribution
- Historical event data: StatsBomb Open Data (https://github.com/hudl/open-data). Credit StatsBomb when publishing.
- Current season data: football-data.org (free tier, personal/educational use).
