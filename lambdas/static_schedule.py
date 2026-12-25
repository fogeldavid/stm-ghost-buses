"""Runs daily: saves the STM schedule when it changes, which builds a schedule history.

The zip is kept as is. The files the pipeline needs are also saved unzipped, because
Spark can read .txt.gz files directly but cannot read inside a zip.
"""

import csv
import gzip
import hashlib
import http.client
import io
import json
import os
import shutil
import tempfile
import time
import urllib.request
import zipfile
from datetime import datetime
from zoneinfo import ZoneInfo

GTFS_URL = "https://www.stm.info/sites/default/files/gtfs/gtfs_stm.zip"
NEEDED = ["routes", "trips", "stop_times", "calendar", "calendar_dates"]
MANIFESTS = "static/manifests/"
RETRY_WAIT = 120  # seconds between tries
RETRY_WINDOW = 690  # no new try after this, so a late success can still save within 15 minutes


def download(path):
    with urllib.request.urlopen(GTFS_URL, timeout=60) as response, open(path, "wb") as out:
        shutil.copyfileobj(response, out)


def download_with_retries(path):
    """Keep trying through short connection problems. Raise the last error if none work."""
    start = time.monotonic()
    while True:
        try:
            return download(path)
        except (OSError, http.client.HTTPException) as error:  # includes HTTP errors and timeouts
            if time.monotonic() - start + RETRY_WAIT > RETRY_WINDOW:
                raise
            print(f"Download failed, trying again in {RETRY_WAIT} seconds: {error}")
            time.sleep(RETRY_WAIT)


def latest_sha(s3, bucket):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=MANIFESTS)
    keys = [item["Key"] for page in pages for item in page.get("Contents", [])]
    if not keys:
        return None
    body = s3.get_object(Bucket=bucket, Key=max(keys))["Body"].read()  # names sort by time
    return json.loads(body)["sha256"]


def save_if_changed(s3, bucket, zip_path, now):
    """Return the new version name, or None when the schedule has not changed."""
    with open(zip_path, "rb") as file:
        sha = hashlib.file_digest(file, "sha256").hexdigest()
    if sha == latest_sha(s3, bucket):
        return None

    local_now = now.astimezone(ZoneInfo("America/Montreal"))
    version = f"{now:%Y%m%dT%H%M%SZ}_{sha[:8]}"
    with zipfile.ZipFile(zip_path) as archive:
        with archive.open("feed_info.txt") as raw:
            info = next(csv.DictReader(io.TextIOWrapper(raw, "utf-8-sig")))
        s3.upload_file(str(zip_path), bucket, f"static/zips/{version}.zip")
        for name in NEEDED:
            with tempfile.NamedTemporaryFile(suffix=".gz") as temp:
                with archive.open(f"{name}.txt") as source:
                    with gzip.open(temp.name, "wb", compresslevel=5) as target:
                        shutil.copyfileobj(source, target, 1024 * 1024)
                key = f"static/tables/{name}/version={version}/{name}.txt.gz"
                s3.upload_file(temp.name, bucket, key)

    # Written last: a version without a manifest is an unfinished upload and is ignored.
    manifest = {
        "version": version,
        "captured_date": f"{local_now:%Y-%m-%d}",
        "feed_start_date": info["feed_start_date"],
        "feed_end_date": info["feed_end_date"],
        "sha256": sha,
    }
    s3.put_object(
        Bucket=bucket, Key=f"{MANIFESTS}{version}.json", Body=json.dumps(manifest).encode()
    )
    return version


def handler(event, context):
    import boto3

    with tempfile.TemporaryDirectory() as folder:
        path = os.path.join(folder, "gtfs.zip")
        download_with_retries(path)
        now = datetime.now(ZoneInfo("UTC"))
        version = save_if_changed(boto3.client("s3"), os.environ["BUCKET"], path, now)
    return {"new_version": version}
