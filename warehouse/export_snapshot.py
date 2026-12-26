"""Export the Gold Parquet tables as single small Parquet files for the public app.

Reads  : <GOLD_DIR>/<table>/   (Spark output, folder of part files)
Writes : <SNAPSHOT_DIR>/<table>.parquet

Usage: python export_snapshot.py
"""
import os
from pathlib import Path

import pyarrow.parquet as pq

GOLD_DIR = Path(os.getenv("GOLD_DIR", "/data/gold"))
SNAPSHOT_DIR = Path(os.getenv("SNAPSHOT_DIR", "/snapshot"))
TABLES = ["team_summary", "team_match_stats", "player_summary", "shot_map"]


def main():
    SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
    for name in TABLES:
        table = pq.read_table(GOLD_DIR / name)
        out = SNAPSHOT_DIR / f"{name}.parquet"
        pq.write_table(table, out, compression="snappy")
        print(f"{name}: {table.num_rows} rows -> {out} ({out.stat().st_size / 1024:.0f} KB)")


if __name__ == "__main__":
    main()
