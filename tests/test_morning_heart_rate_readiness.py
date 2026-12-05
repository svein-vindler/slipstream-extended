import copy
import json
from datetime import UTC, date, datetime, timedelta

import pytest
from test_history_baseline_integration import sdk_store
from test_recent_night_production import GeneralGarmin, NightServer, clock

from pipeline import night_followup, signal_series
from pipeline.health_sync import finalize_days, publish_completed_nights, store_day
from pipeline.native_night import NativeNightReader
from pipeline.night_products import normalize_args, storage_key

DAY = "2026-09-30"


def ms(text):
    return int(datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp() * 1000)


class NightGarmin(GeneralGarmin):
    def __init__(self):
        super().__init__()
        self.start = DAY + "T01:00:00Z"
        self.end = DAY + "T06:00:00Z"
        self.responses = {}
        self.sleep_points = []

    def get_sleep_data(self, day):
        self.calls.append(("sleep", {"day": day}))
        value = {
            "dailySleepDTO": {
                "calendarDate": day,
                "sleepTimeSeconds": int(
                    (
                        datetime.fromisoformat(self.end.replace("Z", "+00:00"))
                        - datetime.fromisoformat(self.start.replace("Z", "+00:00"))
                    ).total_seconds()
                ),
                "sleepStartTimestampGMT": self.start,
                "sleepEndTimestampGMT": self.end,
            },
            "sleepLevels": [{"startGMT": self.start, "endGMT": self.end, "activityLevel": 1}],
        }
        if self.sleep_points:
            value["sleepHeartRate"] = [
                {"startGMT": ms(t), "value": v} for t, v in self.sleep_points
            ]
        return value

    def get_hrv_data(self, day):
        self.calls.append(("hrv", {"day": day}))
        return super().get_hrv_data(day)

    def get_heart_rates(self, day):
        self.calls.append(("heart", {"day": day}))
        return copy.deepcopy(
            self.responses.get(
                day, {"calendarDate": day, "heartRateValues": [[ms(day + "T02:00:00Z"), 57]]}
            )
        )


def seed_daily(store, monkeypatch, day, points, checked):
    class Checked(datetime):
        @classmethod
        def now(cls, tz=None):
            value = cls.fromisoformat(checked.replace("Z", "+00:00"))
            return value.astimezone(tz) if tz else value.replace(tzinfo=None)

    with monkeypatch.context() as phase:
        phase.setattr(signal_series, "datetime", Checked)
        collector = signal_series.DailySignalCollector(store)
        collector.collect(
            day,
            "heart_rate",
            {"calendarDate": day, "heartRateValues": [[ms(t), v] for t, v in points]},
        )
        collector.publish(source_checks=True, refresh_references=False)


def seeded_early_night(
    monkeypatch, *, stored_night=True, point="00:05:00", checked="00:30:00", cross=False
):
    clock(monkeypatch, DAY)
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    server = NightServer()
    store = sdk_store(server)
    g = NightGarmin()
    if cross:
        g.start = "2026-09-29T22:00:00Z"
        seed_daily(
            store, monkeypatch, "2026-09-29", [("2026-09-29T23:00:00Z", 52)], DAY + "T07:00:00Z"
        )
    seed_daily(store, monkeypatch, DAY, [(DAY + "T" + point + "Z", 51)], DAY + "T" + checked + "Z")
    if stored_night:
        records = {}
        for stream, raw in [("sleep", g.get_sleep_data(DAY)), ("hrv", g.get_hrv_data(DAY))]:
            records[stream] = [store_day(store, stream, DAY, raw)]
            finalize_days(store, stream, records[stream])
        publish_completed_nights(store, records)
    g.calls.clear()
    return server, g


def run(server, g):
    return night_followup.run_morning(
        store=sdk_store(server), login=lambda: g, now=datetime(2026, 9, 30, 7, tzinfo=UTC)
    )


def heart_calls(g):
    return [v["day"] for name, v in g.calls if name == "heart"]


def test_early_same_day_ready_does_not_block_finished_night_recheck(monkeypatch):
    server, g = seeded_early_night(monkeypatch)
    assert (
        NativeNightReader(sdk_store(server), timezone="Europe/Oslo").night(DAY)["channels"][
            "heart_rate"
        ]["points"]
        == []
    )
    result = run(server, g)
    assert heart_calls(g) == [DAY]
    assert [
        v["value"]
        for v in NativeNightReader(sdk_store(server), timezone="Europe/Oslo").night(DAY)[
            "channels"
        ]["heart_rate"]["points"]
    ] == [57]
    assert result["heart_rate"]["status"] == "stored"


@pytest.mark.parametrize("stored_night", [True, False])
@pytest.mark.parametrize(
    "point,checked", [("02:15:00", "03:00:00"), ("00:05:00", "07:00:00"), ("02:15:00", "05:59:59")]
)
def test_unfinished_receipt_or_missing_night_points_fetches_once(
    monkeypatch, stored_night, point, checked
):
    server, g = seeded_early_night(
        monkeypatch, stored_night=stored_night, point=point, checked=checked
    )
    run(server, g)
    assert heart_calls(g) == [DAY]
    reader = NativeNightReader(sdk_store(server), timezone="Europe/Oslo")
    source = reader.source("signals", DAY)[0]
    assert {51, 57} <= {p["value"] for p in source["channels"]["heart_rate"]["readings"]}
    assert 57 in [p["value"] for p in reader.night(DAY)["channels"]["heart_rate"]["points"]]


@pytest.mark.parametrize("stored_night", [True, False])
@pytest.mark.parametrize("checked", ["06:00:00", "07:00:00"])
def test_after_wake_relevant_receipt_has_zero_heart_calls(monkeypatch, stored_night, checked):
    server, g = seeded_early_night(
        monkeypatch, stored_night=stored_night, point="02:15:00", checked=checked
    )
    before = {
        k: v
        for k, v in server.objects.items()
        if k.startswith(("health/signals/", "refresh/checks/v1/health/signals/"))
    }
    result = run(server, g)
    assert heart_calls(g) == [] and result["heart_rate"]["status"] == "stored"
    assert all(server.objects[k] == v for k, v in before.items())
    if stored_night:
        assert g.calls == []


@pytest.mark.parametrize("stored_night", [True, False])
def test_valid_day_response_without_night_points_is_partial_but_keeps_hrv(
    monkeypatch, stored_night
):
    server, g = seeded_early_night(monkeypatch, stored_night=stored_night)
    g.responses[DAY] = {"calendarDate": DAY, "heartRateValues": [[ms(DAY + "T00:10:00Z"), 54]]}
    result = run(server, g)
    assert heart_calls(g) == [DAY]
    assert result["heart_rate"]["status"] == "garmin_not_ready" and result["status"] == "partial"
    assert (
        NativeNightReader(sdk_store(server), timezone="Europe/Oslo").night(DAY)["channels"][
            "heart_rate"
        ]["points"]
        == []
    )
    hrv = storage_key(
        normalize_args(
            period="custom",
            start_date=(date.fromisoformat(DAY) - timedelta(days=6)).isoformat(),
            end_date=DAY,
            channel="hrv",
        )
    )
    assert hrv in server.objects
    assert "health/sleep/v1/2026/09/" + DAY + ".json" in server.objects
    assert "health/hrv/2026/09/" + DAY + ".json" in server.objects


@pytest.mark.parametrize("ready", [False, True])
def test_cross_midnight_reuses_qualified_neighbor_and_fetches_only_early_day(monkeypatch, ready):
    server, g = seeded_early_night(
        monkeypatch,
        cross=True,
        point="02:15:00" if ready else "00:05:00",
        checked="07:00:00" if ready else "00:30:00",
    )
    result = run(server, g)
    assert heart_calls(g) == ([] if ready else [DAY])
    assert result["heart_rate"]["status"] == "stored"


def test_neighbor_object_without_hr_is_collected_before_whole_night_validation(monkeypatch):
    server, g = seeded_early_night(monkeypatch, cross=True, point="02:15:00", checked="07:00:00")
    key = signal_series.signal_key("2026-09-29")
    # A different valid signal channel is stored, but this date has no HR receipt.
    sdk_store(server).put(
        key,
        json.dumps(
            {"schema_version": 1, "source": "garmin", "date": "2026-09-29", "channels": {}}
        ).encode(),
        "application/json",
    )
    del server.objects["refresh/checks/v1/health/signals/2026-09-29.json"]
    g.responses["2026-09-29"] = {
        "calendarDate": "2026-09-29",
        "heartRateValues": [[ms("2026-09-29T23:00:00Z"), 53]],
    }
    result = run(server, g)
    assert heart_calls(g) == ["2026-09-29"] and result["heart_rate"]["status"] == "stored"


@pytest.mark.parametrize("stored_night", [True, False])
def test_approved_placeholder_sleep_fallback_keeps_negative_daily_check(monkeypatch, stored_night):
    server, g = seeded_early_night(monkeypatch, stored_night=stored_night)
    before = server.objects["refresh/checks/v1/health/signals/" + DAY + ".json"]
    g.responses[DAY] = {"calendarDate": DAY, "heartRateValues": None, "restingHeartRate": None}
    g.sleep_points = [(DAY + "T02:00:00Z", 59)]
    result = run(server, g)
    assert heart_calls(g) == [DAY] and result["status"] == "partial"
    assert result["heart_rate"]["status"] == "garmin_not_ready"
    assert server.objects["refresh/checks/v1/health/signals/" + DAY + ".json"] == before
    night = NativeNightReader(sdk_store(server), timezone="Europe/Oslo").night(DAY)
    assert [p["value"] for p in night["channels"]["heart_rate"]["points"]] == [59]
    assert sum(name == "sleep" for name, v in g.calls) == 1


@pytest.mark.parametrize("failure", ["denied", "unknown"])
def test_concrete_storage_read_failure_never_starts_provider_retry(monkeypatch, failure):
    from botocore.exceptions import ClientError

    server, g = seeded_early_night(monkeypatch)
    server.denied_key = signal_series.signal_key(DAY)
    server.denial = failure
    with pytest.raises(ClientError if failure == "denied" else TimeoutError):
        run(server, g)
    assert heart_calls(g) == []


@pytest.mark.parametrize("failure", ["denied", "unknown"])
def test_concrete_storage_write_failure_preserves_receipt_and_never_retries(monkeypatch, failure):
    from urllib.parse import unquote, urlsplit

    from botocore.awsrequest import AWSResponse
    from history_storage_fixture import BUCKET, Raw

    from pipeline.night_baseline_refresh import BaselineRefreshStop

    server, garmin = seeded_early_night(monkeypatch)
    key = signal_series.signal_key(DAY)
    proof_key = "refresh/checks/v1/health/signals/" + DAY + ".json"
    before = {name: server.objects[name] for name in (key, proof_key)}
    send = server.send
    attempts = []

    def reject(request):
        target = unquote(urlsplit(request.url).path).removeprefix("/" + BUCKET + "/")
        if request.method == "PUT" and target == key:
            attempts.append(target)
            if failure == "unknown":
                raise TimeoutError("Synthetic unknown write outcome")
            body = b"<Error><Code>AccessDenied</Code></Error>"
            return AWSResponse(request.url, 403, {"content-length": str(len(body))}, Raw(body))
        return send(request)

    monkeypatch.setattr(server, "send", reject)
    with pytest.raises(
        BaselineRefreshStop, match="storage denied or unknown|transport outcome unknown"
    ):
        run(server, garmin)
    assert heart_calls(garmin) == [DAY]
    assert attempts == [key]
    assert {name: server.objects[name] for name in before} == before


def test_postwake_neighbor_without_overlap_is_reused_when_other_day_covers_night(monkeypatch):
    server, garmin = seeded_early_night(
        monkeypatch, cross=True, point="02:15:00", checked="07:00:00"
    )
    seed_daily(
        sdk_store(server),
        monkeypatch,
        "2026-09-29",
        [("2026-09-29T12:00:00Z", 52)],
        DAY + "T07:00:00Z",
    )
    result = run(server, garmin)
    assert garmin.calls == []
    assert result["heart_rate"]["status"] == "stored"


@pytest.mark.parametrize("stored_night", [True, False])
@pytest.mark.parametrize("receipt", ["missing", "stale"])
@pytest.mark.parametrize("failure", ["denied", "unknown"])
def test_unusable_receipt_preflights_source_before_heart_call(
    monkeypatch, stored_night, receipt, failure
):
    from botocore.exceptions import ClientError

    from pipeline.night_baseline_refresh import BaselineRefreshStop

    server, garmin = seeded_early_night(monkeypatch, stored_night=stored_night)
    proof_key = "refresh/checks/v1/health/signals/" + DAY + ".json"
    if receipt == "missing":
        del server.objects[proof_key]
    else:
        proof = json.loads(server.objects[proof_key][0])
        proof["checked_at"] = "2026-09-29T12:00:00Z"
        sdk_store(server).put(proof_key, json.dumps(proof).encode(), "application/json")
    before = {
        key: value
        for key, value in server.objects.items()
        if key.startswith(("health/signals/", "refresh/checks/v1/health/signals/"))
    }
    server.denied_key = signal_series.signal_key(DAY)
    server.denial = failure
    with pytest.raises((ClientError, TimeoutError, BaselineRefreshStop)) as caught:
        run(server, garmin)
    assert heart_calls(garmin) == []
    assert isinstance(caught.value, ClientError if failure == "denied" else TimeoutError)
    assert {
        key: value
        for key, value in server.objects.items()
        if key.startswith(("health/signals/", "refresh/checks/v1/health/signals/"))
    } == before
