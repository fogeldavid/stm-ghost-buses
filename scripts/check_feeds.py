"""Fetch both live feeds once, print counts and sizes, and save the files locally.

Usage: python scripts/check_feeds.py   (needs STM_API_KEY in .env)
"""

import gzip
import os
import sys
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import certifi

# Python from python.org on a Mac has no web certificates until this is set.
os.environ.setdefault("SSL_CERT_FILE", certifi.where())

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "lambdas")]

from collector import FEEDS, fetch_feed, object_key
from ghostbuses.decode import decode_snapshot, decode_trip_updates, decode_vehicles

FILES_PER_DAY = 1440


def read_key():
    env = ROOT / ".env"
    for line in env.read_text().splitlines() if env.exists() else []:
        name, _, value = line.partition("=")
        if name.strip() == "STM_API_KEY" and value.strip():
            return value.strip().strip("\"'")
    sys.exit("STM_API_KEY is missing. Copy .env.example to .env and add your key.")


def main():
    key = read_key()
    for feed, endpoint in FEEDS.items():
        body = gzip.compress(fetch_feed(endpoint, key))
        now = datetime.now(UTC)
        path = ROOT / "data" / object_key(feed, now)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)

        header = decode_snapshot(body)
        rows = decode_vehicles(body) if feed == "vehicle_positions" else decode_trip_updates(body)
        age = now.timestamp() - header["feed_epoch"]
        print(f"\n{feed}: {len(rows)} entities, {age:.0f} s old, {len(body) / 1024:.0f} KB gzipped")
        print(f"  14 days of files: about {len(body) * FILES_PER_DAY * 14 / 1024**3:.1f} GB")
        print(f"  without a trip id: {sum(not row['trip_id'] for row in rows)}")
        print(f"  without a start date: {sum(not row['start_date'] for row in rows)}")
        print(f"  trip status: {dict(Counter(row['trip_relationship'] for row in rows))}")
        print(f"  example: {rows[0] if rows else None}")


if __name__ == "__main__":
    main()
