"""Runs every minute: saves both live STM feeds to S3 exactly as received.

Only the standard library and boto3 are used, because AWS already provides both.
"""

import gzip
import os
import urllib.error
import urllib.request
from datetime import UTC, datetime

BASE_URL = "https://api.stm.info/pub/od/gtfs-rt/ic/v2"
FEEDS = {"vehicle_positions": "vehiclePositions", "trip_updates": "tripUpdates"}
TIMEOUT_SECONDS = 10

_api_key = None  # kept between runs so the key is not looked up every minute


def fetch_feed(endpoint, api_key):
    request = urllib.request.Request(f"{BASE_URL}/{endpoint}", headers={"apiKey": api_key})
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
            body = response.read()
    except urllib.error.HTTPError as error:
        # STM explains bad keys and used-up quotas in the body.
        detail = error.read(200).decode("utf-8", "replace")
        raise RuntimeError(f"HTTP {error.code}: {detail}") from None
    # Every GTFS-realtime message starts with its header field (byte 0x0A).
    # This catches an error page returned with a 200 status.
    if body[:1] != b"\x0a":
        raise RuntimeError(f"response is not GTFS-realtime ({len(body)} bytes)")
    return body


def object_key(feed, fetched_at):
    return f"raw/{feed}/{fetched_at:date=%Y-%m-%d/hour=%H/%Y%m%dT%H%M%SZ}.pb.gz"


def collect(s3, bucket, api_key, fetch=fetch_feed):
    """Save each feed. One failing feed never stops the other from being saved."""
    saved, errors = {}, {}
    for feed, endpoint in FEEDS.items():
        try:
            body = fetch(endpoint, api_key)
            key = object_key(feed, datetime.now(UTC))
            s3.put_object(Bucket=bucket, Key=key, Body=gzip.compress(body))
            saved[feed] = key
        except Exception as error:
            errors[feed] = f"{type(error).__name__}: {error}"
    return saved, errors


def handler(event, context):
    global _api_key
    import boto3

    if _api_key is None:
        parameter = boto3.client("ssm").get_parameter(
            Name=os.environ["STM_KEY_PARAMETER"], WithDecryption=True
        )
        _api_key = parameter["Parameter"]["Value"]
    saved, errors = collect(boto3.client("s3"), os.environ["BUCKET"], _api_key)
    if errors:
        _api_key = None  # the key may have been replaced, so read it again next time
        raise RuntimeError(f"saved={list(saved)} errors={errors}")
    return saved
