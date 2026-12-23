"""Personal-only mornings retain HRV without inventing full-night readiness."""
import base64
import gzip
import json

import pytest

from pipeline.r2_store import R2ReadBoundaryError
from scripts.build_personal_hrv_morning_contract import build_contract


def decode(record):
    body = base64.b64decode(record["base64"])
    return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)


def test_personal_morning_preserves_hrv_through_five_day_gap_without_full_night_receipt():
    first, resumed, repeated = build_contract()["snapshots"]
    for snapshot in (first, resumed, repeated):
        day = snapshot["wake_date"]
        assert snapshot["report"]["status"] == "partial"
        assert snapshot["report"]["streams"]["sleep"]["status"] == "unsupported"
        assert snapshot["report"]["streams"]["hrv"]["days_ready"] == 1
        assert snapshot["hrv_dates"] == [day]
        assert not any(key.startswith("refresh/checks/v1/night/") for key in snapshot["objects"])
        assert not any(key.startswith("health/sleep/") for key in snapshot["objects"])
        receipt = decode(snapshot["objects"][f"refresh/checks/v1/health/hrv/{day}.json"])
        assert receipt["status"] == "ready" and receipt["date"] == day
    old_key = "health/hrv/2026/10/2026-10-25.json"
    assert first["objects"][old_key] == resumed["objects"][old_key]
    curve = decode(first["objects"][old_key])
    assert curve["date"] == "2026-10-25"
    assert curve["source_provider"] == "personal"
    assert all(row["source_provider"] == "personal" for row in curve["readings"])
    assert [row["hrv_ms"] for row in curve["readings"]] == [46, 48]
    assert [row["time_basis"] for row in curve["readings"]] == ["utc", "utc"]
    assert [row["timestamp"] for row in curve["readings"]] == ["2026-10-24T22:05:00", "2026-10-24T22:10:00"]
    index_key = "health/indexes/hrv/v1/2026/10.json"
    index = decode(resumed["objects"][index_key])
    assert [row["date"] for row in index["days"]] == ["2026-10-25", "2026-10-30"]


def test_repeated_personal_morning_accepts_its_own_gzip_canonical():
    _, resumed, repeated = build_contract(repeat=True)["snapshots"]
    key = "health/hrv/2026/10/2026-10-30.json"
    assert resumed["objects"][key] == repeated["objects"][key]


@pytest.mark.parametrize("case", ["unknown_encoding", "false_gzip", "corrupt_gzip", "broken_deflate",
                                  "truncated_gzip", "stored_oversize", "decoded_oversize"])
def test_retention_rejects_unverifiable_storage_without_writes(case):
    from pipeline.health_sync import store_day
    from pipeline.provider_retention import MAX_DECODED_BYTES, MAX_STORED_BYTES
    from pipeline.r2_store import R2Store
    from scripts.benchmark_health_reuse import HealthClient

    class Storage(HealthClient):
        def get_object(self, **kwargs):
            response = super().get_object(**kwargs)
            self.last_body = response["Body"]
            return response

    payload = b'{"source":"garmin","date":"2026-10-25","reading_count":0,"readings":[]}'
    body, encoding = gzip.compress(payload), "gzip"
    if case == "unknown_encoding":
        encoding = "br"
    elif case == "false_gzip":
        body = payload
    elif case == "corrupt_gzip":
        body = b"\x1f\x8bcorrupt"
    elif case == "broken_deflate":
        body = b"\x1f\x8b\x08\x00" + b"\x00" * 6 + b"\x07" + b"\x00" * 8
    elif case == "truncated_gzip":
        body = body[:-4]
    elif case == "stored_oversize":
        body = b" " * (MAX_STORED_BYTES + 1)
    elif case == "decoded_oversize":
        body = gzip.compress(b" " * (MAX_DECODED_BYTES + 1))
    storage = Storage()
    key = "health/hrv/2026/10/2026-10-25.json"
    storage.objects[key] = {"Body": body, "ContentEncoding": encoding}
    before = dict(storage.objects[key])
    store = R2Store(client=storage, bucket="synthetic-morning")
    with pytest.raises((ValueError, R2ReadBoundaryError)):
        store_day(store, "hrv", "2026-10-25", {"hrvSummary": {"calendarDate": "2026-10-25", "lastNightAvg": 47},
                  "hrvReadings": [{"readingTimeGMT": "2026-10-24T22:05:00", "hrvValue": 46}],
                  "_slipstream_source": {"provider": "personal"}})
    assert store.operations["get"] == 1
    assert storage.last_body.closed
    assert storage.writes == [] and storage.objects[key] == before


def test_general_bounded_reader_still_rejects_gzip():
    from pipeline.r2_store import R2Store
    from scripts.benchmark_health_reuse import HealthClient

    storage = HealthClient()
    storage.objects["synthetic.json"] = {"Body": gzip.compress(b"{}"), "ContentEncoding": "gzip"}
    with pytest.raises(R2ReadBoundaryError):
        R2Store(client=storage, bucket="synthetic-morning").get_bounded("synthetic.json", 1024)


@pytest.mark.parametrize("encoding", [None, "", "identity", "gzip"])
def test_retention_keeps_legacy_gzip_metadata_readable(encoding):
    from pipeline.health_sync import store_day
    from pipeline.r2_store import R2Store
    from scripts.benchmark_health_reuse import HealthClient

    storage = HealthClient()
    key = "health/hrv/2026/10/2026-10-25.json"
    old = {"source": "garmin", "date": "2026-10-25", "summary": {"weeklyAvg": 49},
           "reading_count": 1, "readings": [{"timestamp": "2026-10-24T22:00:00Z", "hrv_ms": 44}]}
    storage.objects[key] = {"Body": gzip.compress(json.dumps(old).encode()), "ContentEncoding": encoding}
    store_day(R2Store(client=storage, bucket="synthetic-morning"), "hrv", "2026-10-25", {
        "hrvSummary": {"calendarDate": "2026-10-25", "lastNightAvg": 47},
        "hrvReadings": [{"readingTimeGMT": "2026-10-24T22:05:00", "hrvValue": 46}],
        "_slipstream_source": {"provider": "personal"}})
    stored = json.loads(gzip.decompress(storage.objects[key]["Body"]))
    assert [row["hrv_ms"] for row in stored["readings"]] == [44, 46]
    assert stored["summary"]["weeklyAvg"] == 49


@pytest.mark.parametrize("existing", [True, False], ids=["gzip-preimage", "absent-preimage"])
def test_retention_stops_if_another_publisher_commits_after_its_read(existing):
    from copy import deepcopy

    from pipeline.health_sync import store_day
    from pipeline.night_baseline_refresh import BaselineRefreshStop
    from pipeline.r2_store import R2Store
    from scripts.benchmark_health_reuse import HealthClient

    day = "2026-10-25"
    key = f"health/hrv/2026/10/{day}.json"
    storage = HealthClient()

    def raw(points):
        return {"hrvSummary": {"calendarDate": day, "lastNightAvg": 47},
                "hrvReadings": [{"readingTimeGMT": f"2026-10-24T22:{minute}:00", "hrvValue": value}
                                for minute, value in points],
                "_slipstream_source": {"provider": "personal"}}

    other = R2Store(client=storage, bucket="synthetic-morning")
    if existing:
        assert store_day(other, "hrv", day, raw([("00", 45)]))["written"]
        assert storage.objects[key]["ContentEncoding"] == "gzip"

    class RacingStore(R2Store):
        injected = False

        def get_snapshot(self, requested, **kwargs):
            if requested != key or self.injected:
                return super().get_snapshot(requested, **kwargs)
            self.injected = True
            try:
                return super().get_snapshot(requested, **kwargs)
            finally:
                # A full competing publication commits B after A (or its 404).
                assert store_day(other, "hrv", day, raw([("00", 45), ("10", 49)]))["written"]
                self.committed = deepcopy(storage.objects)
                storage.reset()

    store = RacingStore(client=storage, bucket="synthetic-morning")
    with pytest.raises(BaselineRefreshStop, match="Canonical source changed before publication"):
        store_day(store, "hrv", day, raw([("05", 47)]))
    assert store.injected
    assert [point["hrv_ms"] for point in json.loads(gzip.decompress(
        store.committed[key]["Body"]))["readings"]] == [45, 49]
    assert storage.objects == store.committed
    assert storage.writes == [] and store.operations["put"] == 0
