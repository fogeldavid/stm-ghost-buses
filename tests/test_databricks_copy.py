import io
import json
import urllib.error

import databricks_copy
import pytest
from databricks_copy import Pipeline, Volume, copy_missing

from helpers import FolderS3


class FakeVolume:
    def __init__(self):
        self.files, self.folders, self.broken = {}, set(), set()

    def names(self, folder):
        if folder not in self.folders:
            return None
        return {path.rpartition("/")[2] for path in self.files if path.rpartition("/")[0] == folder}

    def make_folder(self, folder):
        self.folders.add(folder)

    def write(self, path, body):
        if path in self.broken:
            raise RuntimeError("upload failed")
        self.files[path] = body


@pytest.fixture
def s3(tmp_path):
    s3 = FolderS3(tmp_path)
    for key in ("raw/f/hour=01/a", "raw/f/hour=02/b", "static/tables/t/x", "static/manifests/m"):
        s3.put_object("bucket", key, key.encode())
    s3.put_object("bucket", "static/zips/z", b"not needed in Databricks")
    return s3


def test_copies_only_what_is_missing(s3):
    volume = FakeVolume()
    assert sum(copy_missing(s3, "bucket", volume).values()) == 4
    assert volume.files["raw/f/hour=01/a"] == b"raw/f/hour=01/a"
    assert "static/zips/z" not in volume.files

    s3.put_object("bucket", "raw/f/hour=02/c", b"new")
    assert copy_missing(s3, "bucket", volume)["raw/"] == 1


def test_a_failed_file_is_reported_and_copied_next_time(s3):
    volume = FakeVolume()
    volume.broken = {"static/tables/t/x"}
    with pytest.raises(RuntimeError, match="upload failed"):
        copy_missing(s3, "bucket", volume)
    # The unfinished schedule has no manifest yet, so the pipeline ignores it.
    assert "static/manifests/m" not in volume.files

    volume.broken = set()
    copy_missing(s3, "bucket", volume)
    assert {"static/tables/t/x", "static/manifests/m"} <= set(volume.files)


def respond(monkeypatch, *responses):
    """Answer each request with the next status code or body. Returns the requests made."""
    queue, requests = list(responses), []

    def urlopen(request, timeout):
        requests.append(request)
        answer = queue.pop(0)
        if isinstance(answer, int):
            raise urllib.error.HTTPError(request.full_url, answer, "", {}, io.BytesIO(b"reason"))
        return io.BytesIO(answer)

    monkeypatch.setattr("urllib.request.urlopen", urlopen)
    monkeypatch.setattr(databricks_copy.time, "sleep", lambda seconds: None)
    return requests


def test_busy_servers_are_retried_but_refusals_are_not(monkeypatch):
    volume = Volume("https://host/", "my-secret", "/Volumes/a/b/c")
    requests = respond(monkeypatch, 503, 429, b"")
    volume.write("raw/date=1/x", b"data")
    assert len(requests) == 3
    assert requests[0].full_url == (
        "https://host/api/2.0/fs/files/Volumes/a/b/c/raw/date%3D1/x?overwrite=true"
    )

    requests = respond(monkeypatch, 403)
    with pytest.raises(RuntimeError, match="HTTP 403") as error:
        volume.write("raw/x", b"data")
    assert len(requests) == 1
    assert "my-secret" not in str(error.value)


def test_missing_and_oversized_folders(monkeypatch):
    volume = Volume("https://host", "token", "/Volumes/a/b/c")
    respond(monkeypatch, 404)
    assert volume.names("raw/x") is None
    respond(monkeypatch, json.dumps({"contents": [{"name": "a"}], "next_page_token": "p"}).encode())
    with pytest.raises(RuntimeError, match="more files than one page"):
        volume.names("raw/x")


JOB = json.dumps({"jobs": [{"job_id": 7}]}).encode()


def test_pipeline_start_is_safe_to_repeat(monkeypatch):
    requests = respond(monkeypatch, JOB, 503, b'{"run_id": 42}')
    assert Pipeline("https://host/", "token", "my job").start("request-1") == 42
    assert requests[0].full_url == "https://host/api/2.2/jobs/list?name=my+job"
    # Both tries carry the same id, so Databricks starts one run at most.
    sent = [json.loads(request.data) for request in requests[1:]]
    assert sent == [{"job_id": 7, "idempotency_token": "request-1"}] * 2


def test_a_missing_or_refused_pipeline_is_an_error(monkeypatch):
    respond(monkeypatch, b"{}")
    with pytest.raises(RuntimeError, match="found 0"):
        Pipeline("https://host", "token", "job")
    respond(monkeypatch, JOB, 403)
    with pytest.raises(RuntimeError, match="HTTP 403"):
        Pipeline("https://host", "token", "job").start("request-1")


@pytest.mark.parametrize(
    "state, message",
    [
        (None, "Found: none"),
        ({"life_cycle_state": "TERMINATED", "result_state": "FAILED"}, "FAILED"),
        ({"life_cycle_state": "RUNNING"}, "RUNNING"),
    ],
)
def test_check_fails_unless_a_recent_run_succeeded(monkeypatch, state, message):
    runs = [] if state is None else [{"run_id": 1, "state": state}]
    requests = respond(monkeypatch, JOB, json.dumps({"runs": runs}).encode())
    with pytest.raises(RuntimeError, match=message):
        Pipeline("https://host", "token", "job").check(now=100_000)
    assert "start_time_from=89200000" in requests[1].full_url  # 3 hours earlier, in milliseconds


def steps(**results):
    return [{"task_key": key, "state": {"result_state": value}} for key, value in results.items()]


def test_check_accepts_a_successful_run(monkeypatch):
    success = {"result_state": "SUCCESS"}
    done = steps(run="SUCCESS", check_data="SUCCESS", refresh_dashboard="SUCCESS")
    runs = [{"run_id": 1, "state": {"result_state": "FAILED"}}]
    runs.append({"run_id": 2, "state": success, "tasks": done})
    requests = respond(monkeypatch, JOB, json.dumps({"runs": runs}).encode())
    assert Pipeline("https://host", "token", "job").check(now=100_000) == 2
    assert "expand_tasks=true" in requests[1].full_url


def test_check_ignores_a_dashboard_refresh(monkeypatch):
    """Databricks calls a run of one step a success, even when the pipeline step was left out."""
    tasks = steps(run="DISABLED", check_data="DISABLED", refresh_dashboard="SUCCESS")
    runs = [{"run_id": 1, "state": {"result_state": "SUCCESS"}, "tasks": tasks}]
    respond(monkeypatch, JOB, json.dumps({"runs": runs}).encode())
    with pytest.raises(RuntimeError, match="PARTIAL"):
        Pipeline("https://host", "token", "job").check(now=100_000)
