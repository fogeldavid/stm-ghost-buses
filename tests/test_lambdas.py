import gzip
import io
import json
import urllib.error
from datetime import UTC, datetime

import pytest

import collector
import static_schedule
from helpers import FolderS3, write_schedule_zip

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)


def test_both_feeds_are_saved_unchanged(tmp_path):
    saved, errors = collector.collect(
        FolderS3(tmp_path), "bucket", "key", fetch=lambda endpoint, key: endpoint.encode()
    )
    assert errors == {}
    assert gzip.decompress((tmp_path / saved["trip_updates"]).read_bytes()) == b"tripUpdates"


def test_one_failing_feed_does_not_stop_the_other(tmp_path):
    def fetch(endpoint, key):
        if endpoint == "vehiclePositions":
            raise TimeoutError("slow")
        return b"\x0adata"

    saved, errors = collector.collect(FolderS3(tmp_path), "bucket", "key", fetch=fetch)
    assert list(saved) == ["trip_updates"]
    assert list(errors) == ["vehicle_positions"]


def test_file_names_hold_the_utc_fetch_time():
    assert (
        collector.object_key("trip_updates", NOW)
        == "raw/trip_updates/date=2026-12-01/hour=09/20261201T090000Z.pb.gz"
    )


def test_error_pages_are_not_saved_as_data(monkeypatch):
    monkeypatch.setattr("urllib.request.urlopen", lambda *a, **k: io.BytesIO(b"<html>"))
    with pytest.raises(RuntimeError, match="not GTFS-realtime"):
        collector.fetch_feed("tripUpdates", "key")


def test_http_errors_show_the_reason_but_never_the_key(monkeypatch):
    def refuse(request, timeout):
        body = io.BytesIO(b"Invalid API Key")
        raise urllib.error.HTTPError(request.full_url, 400, "Bad Request", {}, body)

    monkeypatch.setattr("urllib.request.urlopen", refuse)
    with pytest.raises(RuntimeError, match="HTTP 400: Invalid API Key") as error:
        collector.fetch_feed("tripUpdates", "my-secret")
    assert "my-secret" not in str(error.value)


def test_schedule_is_saved_only_when_it_changes(tmp_path):
    s3 = FolderS3(tmp_path / "s3")
    first = write_schedule_zip(tmp_path / "a.zip")
    changed = write_schedule_zip(tmp_path / "b.zip", stops="stop_id\n1\n")

    version = static_schedule.save_if_changed(s3, "bucket", first, NOW)
    assert static_schedule.save_if_changed(s3, "bucket", first, NOW) is None
    later = static_schedule.save_if_changed(s3, "bucket", changed, NOW.replace(hour=10))
    assert later > version

    manifest = json.loads((tmp_path / f"s3/static/manifests/{version}.json").read_text())
    assert manifest["captured_date"] == "2026-12-01"
    table = tmp_path / f"s3/static/tables/calendar/version={version}/calendar.txt.gz"
    assert gzip.decompress(table.read_bytes()).startswith(b"service_id,monday")


def fake_downloads(monkeypatch, failures):
    """Make the first downloads fail, on a fake clock so the test does not wait."""
    clock = {"now": 0, "tries": 0}

    def download(path):
        clock["tries"] += 1
        clock["now"] += 16  # how long a failed connection took on 2026-12-25
        if clock["tries"] <= failures:
            raise urllib.error.URLError("Cannot assign requested address")

    monkeypatch.setattr(static_schedule, "download", download)
    monkeypatch.setattr(static_schedule.time, "monotonic", lambda: clock["now"])
    monkeypatch.setattr(
        static_schedule.time, "sleep", lambda seconds: clock.update(now=clock["now"] + seconds)
    )
    return clock


def test_schedule_download_recovers_from_a_short_connection_problem(monkeypatch):
    clock = fake_downloads(monkeypatch, failures=2)
    static_schedule.download_with_retries("unused")
    assert clock["tries"] == 3


def test_schedule_download_still_fails_when_every_try_fails(monkeypatch):
    clock = fake_downloads(monkeypatch, failures=1000)
    with pytest.raises(urllib.error.URLError):
        static_schedule.download_with_retries("unused")
    assert clock["tries"] > 3
    assert clock["now"] < 750  # leaves time before the 15 minute Lambda limit
