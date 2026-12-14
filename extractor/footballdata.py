"""Bronze extractor: football-data.org (current season, changes over time).

Needs a free API key (FOOTBALL_DATA_API_KEY). Free plan = 10 requests/minute,
so we wait between calls. Each run is stored under an ingest_date partition.

Usage: python footballdata.py
"""
import os
import time
from datetime import datetime, timezone

from common import BRONZE, make_session, upload_to_cloud

API = os.getenv("FOOTBALL_DATA_API_BASE", "https://api.football-data.org/v4")
COMPETITIONS = [c.strip() for c in os.getenv("FOOTBALL_DATA_COMPETITIONS", "PL,PD").split(",") if c.strip()]
RESOURCES = ["matches", "standings", "scorers"]


def main():
    key = os.getenv("FOOTBALL_DATA_API_KEY", "").strip()
    if not key:
        print("FOOTBALL_DATA_API_KEY not set -> skipping football-data.org")
        return
    session = make_session()
    session.headers.update({"X-Auth-Token": key})
    ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    for code in COMPETITIONS:
        for resource in RESOURCES:
            resp = session.get(f"{API}/competitions/{code}/{resource}", timeout=30)
            if resp.status_code in (403, 404):
                print(f"{code}/{resource}: not available on your plan (HTTP {resp.status_code})")
            else:
                resp.raise_for_status()
                blob = f"footballdata/{resource}/{code}/ingest_date={ingest_date}/{resource}.json"
                dest = BRONZE / blob
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(resp.content)
                upload_to_cloud(dest, blob)
                print(f"{code}/{resource}: saved -> {dest}")
            time.sleep(7)  # stay under 10 requests/minute


if __name__ == "__main__":
    main()
