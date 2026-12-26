"""Data access: PostgreSQL when DATABASE_URL is set, otherwise Parquet snapshots in ./snapshot.

- Local Docker run  -> reads the live `gold` schema in PostgreSQL.
- Public deployment -> reads the small Parquet snapshots committed in app/snapshot/.
"""
import os
from pathlib import Path

import pandas as pd
import streamlit as st

SNAPSHOT_DIR = Path(__file__).parent / "snapshot"
TABLES = ("team_summary", "team_match_stats", "player_summary", "shot_map")


def _database_url():
    return os.getenv("DATABASE_URL", "").strip() or None


@st.cache_resource
def _engine(url: str):
    from sqlalchemy import create_engine  # imported lazily: not needed in snapshot mode

    return create_engine(url, pool_pre_ping=True)


@st.cache_data(ttl=600, show_spinner=False)
def load_table(name: str) -> pd.DataFrame:
    if name not in TABLES:
        raise ValueError(f"Unknown table: {name}")
    url = _database_url()
    if url:
        df = pd.read_sql(f"SELECT * FROM gold.{name}", _engine(url))
    else:
        path = SNAPSHOT_DIR / f"{name}.parquet"
        if not path.exists():
            raise FileNotFoundError(
                f"{path} not found. Run: docker compose run --rm warehouse python export_snapshot.py"
            )
        df = pd.read_parquet(path)
    if "match_date" in df.columns:
        df["match_date"] = pd.to_datetime(df["match_date"])
    return df


def data_source_label() -> str:
    return "PostgreSQL (live)" if _database_url() else "Parquet snapshot"
