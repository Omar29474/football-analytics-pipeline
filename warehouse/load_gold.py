"""Load the Gold Parquet tables into PostgreSQL (schema `gold`).

Each table is loaded in ONE transaction: TRUNCATE + INSERT. A re-run gives the same
result (idempotent) and a failure rolls back, so the tables are never half-loaded.
After loading, row counts in Postgres are compared with the Parquet files.

Usage: python load_gold.py
"""
import os
from pathlib import Path

import psycopg2
import pyarrow.parquet as pq
from psycopg2.extras import execute_values

GOLD_DIR = Path(os.getenv("GOLD_DIR", "/data/gold"))
TABLES = ["team_match_stats", "team_summary", "player_summary", "shot_map"]


def connect():
    return psycopg2.connect(
        host=os.getenv("WAREHOUSE_HOST", "localhost"),
        port=int(os.getenv("WAREHOUSE_PORT", "5432")),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
    )


def create_schema(conn):
    sql = (Path(__file__).parent / "schema.sql").read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.commit()


def load_table(conn, name):
    table = pq.read_table(GOLD_DIR / name)  # a folder of Parquet part files
    columns = table.column_names
    rows = [tuple(row[c] for c in columns) for row in table.to_pylist()]
    col_list = ", ".join(f'"{c}"' for c in columns)
    with conn.cursor() as cur:
        cur.execute(f"TRUNCATE TABLE gold.{name} RESTART IDENTITY")
        if rows:
            execute_values(
                cur, f"INSERT INTO gold.{name} ({col_list}) VALUES %s", rows, page_size=1000
            )
        cur.execute(f"SELECT COUNT(*) FROM gold.{name}")
        loaded = cur.fetchone()[0]
    if loaded != len(rows):
        conn.rollback()
        raise RuntimeError(f"{name}: expected {len(rows)} rows, found {loaded}")
    conn.commit()
    print(f"gold.{name}: {loaded} rows loaded")


def main():
    conn = connect()
    try:
        create_schema(conn)
        for name in TABLES:
            try:
                load_table(conn, name)
            except Exception:
                conn.rollback()
                raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
