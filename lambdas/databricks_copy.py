"""Runs daily: copies files that are in S3 but not yet in the Databricks volume.

Databricks cannot read the bucket directly, because this type of AWS account refuses
requests from outside accounts. Each run compares both sides, so nothing has to remember
what was copied, and a failed run is repaired by the next one.
"""

import base64
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

THREADS = 16
ATTEMPTS = 4
RETRY_STATUS = {408, 429, 500, 502, 503, 504}
# Manifests go last: the pipeline only uses a schedule version once its manifest exists.
PREFIXES = ("raw/", "static/tables/", "static/manifests/")


class Volume:
    """The few Databricks Files API calls needed here."""

    def __init__(self, host, token, root):
        self.host, self.token, self.root = host.rstrip("/"), token, root.rstrip("/")

    def _call(self, method, kind, path, body=None):
        url = f"{self.host}/api/2.0/fs/{kind}{urllib.parse.quote(f'{self.root}/{path}')}"
        if method == "PUT" and kind == "files":
            url += "?overwrite=true"
        headers = {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/octet-stream",
        }
        for attempt in range(1, ATTEMPTS + 1):
            request = urllib.request.Request(url, data=body, headers=headers, method=method)
            try:
                with urllib.request.urlopen(request, timeout=120) as response:
                    return response.read()
            except urllib.error.HTTPError as error:
                if error.code not in RETRY_STATUS or attempt == ATTEMPTS:
                    detail = error.read(300).decode("utf-8", "replace")
                    raise RuntimeError(f"{method} {path}: HTTP {error.code} {detail}") from None
            except (urllib.error.URLError, TimeoutError):
                if attempt == ATTEMPTS:
                    raise
            time.sleep(2**attempt)

    def names(self, folder):
        """File names in a folder, or None when the folder does not exist."""
        try:
            body = self._call("GET", "directories", folder)
        except RuntimeError as error:
            if "HTTP 404" in str(error):
                return None
            raise
        # A page holds 1,000 entries by default. Our folders hold at most 60 or so.
        listing = json.loads(body or b"{}")
        if listing.get("next_page_token"):
            raise RuntimeError(f"{folder} has more files than one page")
        return {item["name"] for item in listing.get("contents", [])}

    def make_folder(self, folder):
        self._call("PUT", "directories", folder)

    def write(self, path, body):
        self._call("PUT", "files", path, body)


def list_by_folder(s3, bucket, prefix):
    folders = defaultdict(list)
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            folder, _, name = item["Key"].rpartition("/")
            folders[folder].append(name)
    return folders


def copy_missing(s3, bucket, volume, prefixes=PREFIXES):
    """Copy what is missing and return how many files were copied per prefix."""
    copied = {}
    with ThreadPoolExecutor(THREADS) as pool:

        def missing_from(item):
            folder, names = item
            existing = volume.names(folder)
            if existing is None:
                volume.make_folder(folder)
                existing = set()
            return [f"{folder}/{name}" for name in names if name not in existing]

        def copy(key):
            volume.write(key, s3.get_object(Bucket=bucket, Key=key)["Body"].read())

        for prefix in prefixes:
            folders = list_by_folder(s3, bucket, prefix)
            keys = [key for part in pool.map(missing_from, folders.items()) for key in part]
            # list() waits for every copy and raises the first error, if any.
            copied[prefix] = len(list(pool.map(copy, keys)))
    return copied


def get_token(host, client_id, client_secret):
    """Exchange the robot account's credentials for a one-hour token."""
    login = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
    request = urllib.request.Request(
        f"{host.rstrip('/')}/oidc/v1/token",
        data=b"grant_type=client_credentials&scope=all-apis",
        headers={"Authorization": f"Basic {login}"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read())["access_token"]


def handler(event, context):
    import boto3

    parameter = boto3.client("ssm").get_parameter(
        Name=os.environ["DATABRICKS_PARAMETER"], WithDecryption=True
    )
    login = json.loads(parameter["Parameter"]["Value"])
    host = os.environ["DATABRICKS_HOST"]
    token = get_token(host, login["client_id"], login["client_secret"])
    volume = Volume(host, token, os.environ["DATABRICKS_VOLUME"])
    return copy_missing(boto3.client("s3"), os.environ["BUCKET"], volume)
