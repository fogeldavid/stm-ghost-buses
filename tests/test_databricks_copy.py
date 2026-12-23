import io
import json
import urllib.error

import databricks_copy
import pytest
from databricks_copy import Volume, copy_missing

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
