"""Bronze extractor: StatsBomb Open Data (historical, event-level football data).

The files are static, so each one is downloaded once and stored unchanged
(raw bytes). Re-running is safe: files that already exist are skipped.

Usage:
    python statsbomb.py --list            # show available competitions/seasons
    python statsbomb.py                   # download the targets from STATSBOMB_TARGETS
Data source: StatsBomb (https://github.com/hudl/open-data). Credit StatsBomb if you publish anything.
"""
import argparse
import json
import os
import time

from common import BRONZE, make_session, upload_to_azure

RAW_BASE = os.getenv(
    "STATSBOMB_RAW_BASE",
    "https://raw.githubusercontent.com/hudl/open-data/master/data",
)
# Format: "Competition name|Season name;Competition name|Season name"
TARGETS = os.getenv("STATSBOMB_TARGETS", "FIFA World Cup|2022")
MAX_MATCHES = int(os.getenv("MAX_MATCHES", "20"))


def download(session, rel_path):
    """Download RAW_BASE/rel_path into bronze/statsbomb/rel_path (skip if present)."""
    dest = BRONZE / "statsbomb" / rel_path
    if dest.exists():
        return dest, False
    resp = session.get(f"{RAW_BASE}/{rel_path}", timeout=60)
    resp.raise_for_status()
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(resp.content)
    upload_to_azure(dest, f"statsbomb/{rel_path}")
    return dest, True


def load_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--list", action="store_true", help="list competitions and exit")
    parser.add_argument("--max-matches", type=int, default=MAX_MATCHES)
    args = parser.parse_args()

    session = make_session()
    comps_path, _ = download(session, "competitions.json")
    comps = load_json(comps_path)

    if args.list:
        print("competition_name | season_name | competition_id | season_id")
        for c in sorted(comps, key=lambda r: (r["competition_name"], r["season_name"])):
            print(f'{c["competition_name"]} | {c["season_name"]} | {c["competition_id"]} | {c["season_id"]}')
        return

    for target in [t.strip() for t in TARGETS.split(";") if t.strip()]:
        comp_name, season_name = [p.strip().lower() for p in target.split("|")]
        rows = [
            c for c in comps
            if c["competition_name"].lower() == comp_name and c["season_name"].lower() == season_name
        ]
        if not rows:
            print(f"No match for '{target}'. Run with --list to see the exact names.")
            continue
        for c in rows:
            cid, sid = c["competition_id"], c["season_id"]
            matches_path, _ = download(session, f"matches/{cid}/{sid}.json")
            matches = load_json(matches_path)[: args.max_matches]
            print(f'{c["competition_name"]} {c["season_name"]}: {len(matches)} matches')
            for m in matches:
                mid = m["match_id"]
                _, new_e = download(session, f"events/{mid}.json")
                _, new_l = download(session, f"lineups/{mid}.json")
                print(f"  match {mid}: events {'downloaded' if new_e else 'cached'}, "
                      f"lineups {'downloaded' if new_l else 'cached'}")
                if new_e or new_l:
                    time.sleep(0.2)  # be polite to GitHub


if __name__ == "__main__":
    main()
