"""Runs daily: copies new files from S3 to a Databricks volume, then starts the pipeline.

Databricks cannot read the bucket directly, because this type of AWS account refuses
requests from outside accounts. Each run compares both sides, so nothing has to remember
what was copied, and a failed run is repaired by the next one.

A second Lambda uses check_handler later in the morning. It fails, which sends an email,
when the pipeline did not finish. A run that never starts sends no email by itself.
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
CHECK_HOURS = 3  # the check runs two hours after the copy
STEPS = ("run", "check_data")  # tasks in databricks.yml that must succeed


def send(method, url, token, body=None, content_type="application/json"):
    """Make one Databricks request, retrying when the server is busy or unreachable."""
    headers = {"Authorization": f"Bearer {token}", "Content-Type": content_type}
    for attempt in range(1, ATTEMPTS + 1):
        request = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            if error.code not in RETRY_STATUS or attempt == ATTEMPTS:
                detail = error.read(300).decode("utf-8", "replace")
                path = urllib.parse.unquote(urllib.parse.urlsplit(url).path)
                raise RuntimeError(f"{method} {path}: HTTP {error.code} {detail}") from None
        except (urllib.error.URLError, TimeoutError):
            if attempt == ATTEMPTS:
                raise
        time.sleep(2**attempt)


class Volume:
    """The few Databricks Files API calls needed here."""

    def __init__(self, host, token, root):
        self.host, self.token, self.root = host.rstrip("/"), token, root.rstrip("/")

    def _call(self, method, kind, path, body=None):
        url = f"{self.host}/api/2.0/fs/{kind}{urllib.parse.quote(f'{self.root}/{path}')}"
        if method == "PUT" and kind == "files":
            url += "?overwrite=true"
        return send(method, url, self.token, body, "application/octet-stream")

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


class Pipeline:
    """The Databricks job that cleans the data and labels trips."""

    def __init__(self, host, token, name):
        self.api, self.token = f"{host.rstrip('/')}/api/2.2/jobs", token
        query = urllib.parse.urlencode({"name": name})
        jobs = self._call("GET", f"list?{query}").get("jobs", [])
        if len(jobs) != 1:
            raise RuntimeError(f"Expected one Databricks job named {name}, found {len(jobs)}")
        self.job_id = jobs[0]["job_id"]

    def _call(self, method, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        return json.loads(send(method, f"{self.api}/{path}", self.token, data))

    def start(self, request_id):
        """Start a run. Repeating a request id returns the first run, not a second one."""
        body = {"job_id": self.job_id, "idempotency_token": request_id}
        return self._call("POST", "run-now", body)["run_id"]

    def check(self, now):
        """Return the id of a recent successful run, or raise when there is none."""
        since = int((now - CHECK_HOURS * 3600) * 1000)
        query = urllib.parse.urlencode(
            {"job_id": self.job_id, "start_time_from": since, "expand_tasks": "true"}
        )
        runs = self._call("GET", f"runs/list?{query}").get("runs", [])
        found = []
        for run in runs:
            state = run.get("state", {})
            result = state.get("result_state") or state.get("life_cycle_state")
            steps = {
                task["task_key"]: task.get("state", {}).get("result_state")
                for task in run.get("tasks", [])
            }
            if result == "SUCCESS" and all(steps.get(step) == "SUCCESS" for step in STEPS):
                return run["run_id"]
            # A run of the dashboard step alone succeeds without touching the data.
            found.append("PARTIAL" if result == "SUCCESS" else result)
        raise RuntimeError(
            f"No successful pipeline run in the last {CHECK_HOURS} hours. Found: {found or 'none'}"
        )


def sign_in():
    """Return the workspace address and a token for the robot account."""
    import boto3

    parameter = boto3.client("ssm").get_parameter(
        Name=os.environ["DATABRICKS_PARAMETER"], WithDecryption=True
    )
    login = json.loads(parameter["Parameter"]["Value"])
    host = os.environ["DATABRICKS_HOST"]
    return host, get_token(host, login["client_id"], login["client_secret"])


def handler(event, context):
    import boto3

    host, token = sign_in()
    volume = Volume(host, token, os.environ["DATABRICKS_VOLUME"])
    copied = copy_missing(boto3.client("s3"), os.environ["BUCKET"], volume)
    # AWS keeps the same request id when it retries a failed run.
    run_id = Pipeline(host, token, os.environ["DATABRICKS_JOB"]).start(context.aws_request_id)
    return {"copied": copied, "pipeline_run": run_id}


def check_handler(event, context):
    host, token = sign_in()
    return {"pipeline_run": Pipeline(host, token, os.environ["DATABRICKS_JOB"]).check(time.time())}
