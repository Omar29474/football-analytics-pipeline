"""Upload everything already in the local Bronze folder to the configured cloud (S3 / Azure).

Use once after enabling the cloud upload, because files that were already
downloaded are skipped by statsbomb.py. Safe to re-run (overwrites same keys).

Usage: python sync_to_cloud.py
"""
from common import BRONZE, upload_to_cloud


def main():
    files = sorted(p for p in BRONZE.rglob("*") if p.is_file())
    print(f"Uploading {len(files)} files from {BRONZE} ...")
    for i, path in enumerate(files, 1):
        key = path.relative_to(BRONZE).as_posix()
        upload_to_cloud(path, key)
        if i % 10 == 0 or i == len(files):
            print(f"  {i}/{len(files)} done")


if __name__ == "__main__":
    main()
