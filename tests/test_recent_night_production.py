"""Normal night entry points, real R2 SDK, synthetic HTTP and Garmin reads."""

import copy
import gzip
import importlib
import json
import sys
from datetime import date, datetime, timedelta, timezone
from urllib.parse import unquote, urlsplit

import pytest
from botocore.awsrequest import AWSResponse
from botocore.exceptions import ClientError
from history_storage_fixture import BUCKET, Raw
from test_history_baseline_integration import sdk_store
from test_rolling_reference_sources import RevisionServer

from pipeline import health_detail_backfill, latest_night, night_followup, refresh
from pipeline.health_sync import store_day
from pipeline.night_products import normalize_args, storage_key
from pipeline.signal_series import DailySignalCollector, signal_key
from scripts.benchmark_summary_windows import SummaryGarmin
from scripts.build_health_contract import FIXTURE, FixtureGarmin

DAY = "2026-09-30"


class NightServer(RevisionServer):
    def send(self, request):
        # The fixture also serves ordinary source/index/freshness SDK operations,
        # outside the reference component's streaming observer.
        old = request.stream_output
        try:
            request.stream_output = True
            key = unquote(urlsplit(request.url).path).removeprefix("/" + BUCKET + "/")
            if request.method == "GET" and key == getattr(self, "denied_key", None):
                if self.denial == "unknown":
                    raise TimeoutError("Synthetic unknown GET outcome")
                body = b"<Error><Code>AccessDenied</Code></Error>"
                return AWSResponse(request.url, 403, {"content-length": str(len(body))}, Raw(body))
            return super().send(request)
        finally:
            request.stream_output = old


class Garmin(FixtureGarmin):
    def __init__(self, case_id="ordinary"):
        cases = json.loads(FIXTURE.read_text(encoding="utf-8"))["cases"]
        self.case = next(item for item in cases if item["id"] == case_id)
        super().__init__([self.case])
        self.hr = {}

    def get_heart_rates(self, day):
        self.calls.append(["heart_rate", day])
        return copy.deepcopy(self.hr.get(day, {
            "calendarDate": day,
            "heartRateValues": [[int(datetime.fromisoformat(day).replace(
                tzinfo=timezone.utc).timestamp() * 1000), 55]],
        }))

    def get_activities_by_date(self, *args, **kwargs):
        return []


def clock(monkeypatch, day=DAY):
    class Calendar(date):
        @classmethod
        def today(cls):
            return cls.fromisoformat(day)

    monkeypatch.setattr("pipeline.freshness.date", Calendar)
    class Instant(datetime):
        @classmethod
        def now(cls, tz=None):
            instant = cls.fromisoformat(day + "T07:00:00+00:00")
            return instant.astimezone(tz) if tz else instant.replace(tzinfo=None)

    for module in ("latest_night", "health_sync", "signal_series", "freshness", "night_baseline_refresh",
                   "night_followup"):
        monkeypatch.setattr(f"pipeline.{module}.datetime", Instant)
    for module in ("refresh", "refresh_summaries", "summary_publication"):
        monkeypatch.setattr(f"pipeline.{module}.datetime", Instant)
    monkeypatch.setattr("pipeline.recent_health.date", Calendar)
    monkeypatch.setattr("pipeline.recent_body.date", Calendar)
    monkeypatch.setenv("HEALTH_TIMEZONE", "Europe/Oslo")


def test_targeted_recent_night_retains_standard_hr_and_bound_source_checks(monkeypatch):
    clock(monkeypatch)
    server, garmin = NightServer(), Garmin()
    store = sdk_store(server)

    result = latest_night.run(run_id="10", wake_date=DAY, store=store, garmin=garmin)

    assert signal_key(DAY) in server.objects, "Targeted night discarded the HR source curve"
    payload = json.loads(gzip.decompress(store.get(signal_key(DAY))))
    assert payload["channels"]["heart_rate"]["readings"][0]["value"] == 55
    proof = json.loads(store.get(f"refresh/checks/v1/health/signals/{DAY}.json"))
    assert proof["source_key"] == signal_key(DAY) and proof["status"] == "ready"
    assert result["heart_rate_status"] == "stored"
    assert not any("reload" in call[0].lower() for call in garmin.calls)
    print(json.dumps({"synthetic_night_ledger": "targeted", "garmin_calls": len(garmin.calls),
                      "r2": store.operations, "component": result["baseline_refresh"]["component_operations"]}))


def test_targeted_recent_night_publishes_both_channels_all_three_windows(monkeypatch):
    clock(monkeypatch)
    server, garmin = NightServer(), Garmin()
    store = sdk_store(server)

    result = latest_night.run(run_id="11", wake_date=DAY, store=store, garmin=garmin)

    for width, first in ((28, "2026-09-03"), (30, "2026-09-01"), (90, "2026-07-03")):
        for channel in ("heart_rate", "hrv"):
            key = storage_key(normalize_args(start_date=first, end_date=DAY,
                                             period="custom", channel=channel))
            assert key in server.objects, f"Missing {width}-day {channel} product"
            product = json.loads(store.get(key))
            assert product["nights_requested"] == width
            assert product["contributing_nights"] == 1
    assert result["baseline_refresh"]["selected_remaining"] == 0


def test_normal_scheduled_command_fills_hr_then_reuses_a_qualified_complete_night(monkeypatch):
    clock(monkeypatch)
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    server, garmin = NightServer(), Garmin()
    store = sdk_store(server)
    store.put("summary/health_daily.csv", b"Date,Sleep Seconds,Weight KG\n", "text/csv")
    options = {"store_factory": lambda: store, "login": lambda: garmin,
               "now": datetime(2026, 9, 30, 7, tzinfo=timezone.utc)}

    result = night_followup.run_command(health_detail_backfill.run, **options)

    assert signal_key(DAY) in server.objects, "Ordinary scheduled night follow-up omitted HR"
    assert result["sleep"]["status"] == "complete"
    garmin.calls.clear()
    night_followup.run_command(health_detail_backfill.run, **options)
    assert garmin.calls == [], "A fully qualified same-night source was fetched twice"


@pytest.mark.parametrize("bad", [{}, {"calendarDate": "2026-09-29", "heartRateValues": []}])
def test_malformed_recent_hr_never_becomes_not_ready_or_canonical_data(monkeypatch, bad):
    clock(monkeypatch)
    server, garmin = NightServer(), Garmin()
    garmin.hr = {"2026-09-29": bad, DAY: bad}
    store = sdk_store(server)

    result = latest_night.run(run_id="12", wake_date=DAY, store=store, garmin=garmin)

    assert result["heart_rate_status"] == "import_error"
    assert result["source_checked"] is False
    assert signal_key(DAY) not in server.objects
    assert not any(key.startswith("refresh/checks/v1/health/signals/") for key in server.objects)


@pytest.mark.parametrize("extra,remove,expected", [
    ({}, (), "garmin_not_ready"),
    ({"summaryDate": "2026-09-27"}, (), "invalid_response"),
    ({}, ("restingHeartRate",), "invalid_response"),
])
def test_night_daily_pulse_placeholder_never_publishes_curve_or_receipt(monkeypatch, extra, remove, expected):
    clock(monkeypatch)
    server, garmin = NightServer(), Garmin()
    store = sdk_store(server)
    sleep = garmin.get_sleep_data(DAY)
    store_day(store, "sleep", DAY, sleep)
    garmin.calls.clear()
    prior = "2026-09-29"
    for day in (prior, DAY):
        raw = {"calendarDate": day, "heartRateValues": None, "restingHeartRate": None, **extra}
        for key in remove:
            del raw[key]
        garmin.hr[day] = raw
    before = dict(server.objects)
    server.puts.clear()

    result = latest_night.collect_heart_rate(
        store, garmin, [DAY], timezone="Europe/Oslo", sleep_sources={DAY: sleep})

    assert garmin.calls == [["heart_rate", prior], ["heart_rate", DAY]]
    assert result["source_results"] == [{"date": day, "status": expected} for day in (prior, DAY)]
    assert result["status"] == ("garmin_not_ready" if expected == "garmin_not_ready" else "import_error")
    assert result["source_records"] == []
    assert server.puts == [] and server.objects == before


@pytest.mark.parametrize("source", [
    "supplied", "exact_read", "malformed_daily", "wrong_sleep", "precollected", "changed_preimage",
    "legacy_envelope", "conflicting_sleep_samples",
])
def test_wake_pulse_fills_only_missing_points_with_truthful_provenance(monkeypatch, source):
    from pipeline.native_night import NativeNightReader

    clock(monkeypatch)
    server, garmin = NightServer(), Garmin()
    store = sdk_store(server)
    sleep = garmin.get_sleep_data(DAY)
    store_day(store, "sleep", DAY, sleep)
    previous_day = "2026-09-29"
    early = int(datetime.fromisoformat(previous_day + "T23:59:00+00:00").timestamp() * 1000)
    late = int(datetime.fromisoformat(DAY + "T01:00:00+00:00").timestamp() * 1000)
    outside = int(datetime.fromisoformat(DAY + "T18:00:00+00:00").timestamp() * 1000)
    sleep["sleepHeartRate"] = [
        {"startGMT": early, "value": 61}, {"startGMT": late, "value": 62},
        {"startGMT": late + 60_000, "value": 0}, {"startGMT": late + 120_000, "value": None},
        {"startGMT": outside, "value": 63},
    ]
    if source == "conflicting_sleep_samples":
        sleep["sleepHeartRate"].append({"startGMT": late, "value": 64})
    if source == "wrong_sleep":
        sleep["dailySleepDTO"]["calendarDate"] = previous_day
    garmin.responses["sleep", DAY] = sleep
    ga = DailySignalCollector(store)
    ga.collect(previous_day, "heart_rate", {"calendarDate": previous_day, "heartRateValues": [[early, 81]]})
    ga.collect(DAY, "body_battery", {"calendarDate": DAY, "bodyBatteryValuesArray": [[late, 41]]})
    ga.publish(source_checks=True, refresh_references=False)
    if source == "legacy_envelope":
        key = signal_key(DAY)
        server.objects[key + ".gz"] = server.objects.pop(key)
        server.metadata[key + ".gz"] = server.metadata.pop(key)
    garmin.hr[DAY] = ({"calendarDate": DAY, "heartRateValues": None, "restingHeartRate": None}
                      if source != "malformed_daily" else {})
    garmin.calls.clear()
    server.puts.clear()
    before = dict(server.objects)
    supplied = None if source == "exact_read" else {DAY: sleep}

    if source == "changed_preimage":
        from pipeline import night_baseline_refresh

        publish = night_baseline_refresh.publish_source

        def changed(store, key, data, content_type, **kwargs):
            assert key == signal_key(DAY) and "expected_preimage" in kwargs
            concurrent = json.loads(gzip.decompress(server.objects[key][0]))
            concurrent["channels"]["body_battery"]["readings"][0]["value"] = 42
            server.objects[key] = (gzip.compress(json.dumps(concurrent).encode()), '"concurrent"')
            return publish(store, key, data, content_type, **kwargs)

        monkeypatch.setattr(night_baseline_refresh, "publish_source", changed)
        with pytest.raises(night_baseline_refresh.BaselineRefreshStop, match="Canonical source changed"):
            latest_night.collect_heart_rate(
                store, garmin, [DAY], timezone="Europe/Oslo", reuse_checks=True, sleep_sources=supplied)
        assert server.puts == [] and server.objects[signal_key(DAY)][1] == '"concurrent"'
        return
    if source == "precollected":
        from pipeline import recent_health

        daily = DailySignalCollector(store)
        daily.collect(DAY, "heart_rate", garmin.hr[DAY])
        checks = daily.publish(source_checks=True, refresh_references=False)
        report = recent_health.run(
            days=1, store=store, garmin=garmin, night_references=True, source_only_night=True,
            heart_rate=checks)["heart_rate"]
        assert garmin.calls == [["sleep", DAY], ["hrv", DAY]]
    else:
        report = latest_night.collect_heart_rate(
            store, garmin, [DAY], timezone="Europe/Oslo", reuse_checks=True, sleep_sources=supplied)
        assert garmin.calls == ([["heart_rate", DAY], ["sleep", DAY]] if source == "exact_read"
                                else [["heart_rate", DAY]])
    assert f"refresh/checks/v1/health/signals/{DAY}.json" not in server.objects
    assert server.objects[signal_key(previous_day)] == before[signal_key(previous_day)]
    if source in {"malformed_daily", "wrong_sleep", "legacy_envelope", "conflicting_sleep_samples"}:
        assert server.puts == [] and server.objects == before
        assert "sleep_pulse_wake_dates" not in report
        return
    assert report["sleep_pulse_wake_dates"] == [DAY]
    assert {"date": DAY, "status": "garmin_not_ready"} in report["source_results"]
    day = json.loads(gzip.decompress(store.get(signal_key(DAY))))
    pulse = day["channels"]["heart_rate"]
    assert pulse["source_method"] == "get_sleep_data" and pulse["source_field"] == "sleepHeartRate"
    assert pulse["sleep_wake_date"] == DAY
    assert set(pulse["quality_flags"]) == {"partial_source", "source_completeness_unknown"}
    assert [(r["timestamp"], r["value"], r["timestamp_field"]) for r in pulse["readings"]] == [
        (late, 62, "sleepHeartRate[].startGMT")]
    assert day["channels"]["body_battery"]["readings"][0]["value"] == 41
    native = NativeNightReader(store, timezone="Europe/Oslo").night(DAY)["channels"]["heart_rate"]
    assert [(r["source_timestamp"], r["value"]) for r in native["points"]] == [(early, 81), (late, 62)]


def test_later_daily_pulse_keeps_its_point_over_cross_midnight_sleep_fallback(monkeypatch):
    from pipeline.native_night import NativeNightReader

    clock(monkeypatch)
    server, garmin = NightServer(), Garmin()
    store = sdk_store(server)
    sleep = garmin.get_sleep_data(DAY)
    store_day(store, "sleep", DAY, sleep)
    prior = "2026-09-29"
    first = int(datetime.fromisoformat(prior + "T23:59:00+00:00").timestamp() * 1000)
    second = int(datetime.fromisoformat(DAY + "T01:00:00+00:00").timestamp() * 1000)
    sleep["sleepHeartRate"] = [{"startGMT": first, "value": 61}, {"startGMT": second, "value": 62}]
    for day in (prior, DAY):
        garmin.hr[day] = {"calendarDate": day, "heartRateValues": None, "restingHeartRate": None}

    latest_night.collect_heart_rate(store, garmin, [DAY], timezone="Europe/Oslo", sleep_sources={DAY: sleep})
    wake_before_daily = server.objects[signal_key(DAY)]
    earlier = NativeNightReader(store, timezone="Europe/Oslo").night(DAY)["channels"]["heart_rate"]
    assert [(point["source_timestamp"], point["value"]) for point in earlier["points"]] == [
        (first, 61), (second, 62)]
    assert signal_key(prior) not in server.objects

    ordinary = DailySignalCollector(store)
    ordinary.collect(prior, "heart_rate", {"calendarDate": prior, "heartRateValues": [[first, 81]]})
    ordinary.publish(source_checks=True, refresh_references=False)

    later = NativeNightReader(store, timezone="Europe/Oslo").night(DAY)["channels"]["heart_rate"]
    assert [(point["source_timestamp"], point["value"], point["timestamp_field"]) for point in later["points"]] == [
        (first, 81, "heartRateValues[][0]"), (second, 62, "sleepHeartRate[].startGMT")]
    assert later["quality"]["conflicting_timestamps"] == 0
    assert server.objects[signal_key(DAY)] == wake_before_daily


class GeneralGarmin(SummaryGarmin):
    def connectapi(self, path, params=None):
        if path == self.garmin_connect_activities:
            self.calls.append((path, params))
            return []
        return super().connectapi(path, params)

    def get_sleep_data(self, day):
        before = (date.fromisoformat(day) - timedelta(days=1)).isoformat()
        return {"dailySleepDTO": {"calendarDate": day, "sleepTimeSeconds": 25200,
            "sleepStartTimestampGMT": before + "T21:30:00Z",
            "sleepEndTimestampGMT": day + "T04:30:00Z"},
            "sleepLevels": [{"startGMT": before + "T21:30:00Z",
                             "endGMT": day + "T04:30:00Z", "activityLevel": 1}]}

    def get_hrv_data(self, day):
        return {"hrvSummary": {"calendarDate": day, "lastNightAvg": 44},
                "hrvReadings": [{"readingTimeGMT": day + "T01:00:00Z", "hrvValue": 44}]}

    def get_heart_rates(self, day):
        self.calls.append(("heart", {"day": day}))
        return {"calendarDate": day, "heartRateValues": [[int(datetime.fromisoformat(day).replace(
            tzinfo=timezone.utc).timestamp() * 1000), 55]]}


def test_general_refresh_without_activity_changes_reuses_hr_and_generates_night_windows(
    monkeypatch, tmp_path,
):
    clock(monkeypatch)
    # The current-only producer and its deadline must share the test's UTC day.
    for module in ("fresh_night_references", "reference_bulk_budget", "summary_export"):
        monkeypatch.setattr(f"pipeline.{module}.datetime", latest_night.datetime)
    from pipeline.night_baseline_refresh import QUEUE_KEY

    monkeypatch.setattr("pipeline.sources.garmin_health.time.sleep", lambda _: None)
    server, garmin = NightServer(), GeneralGarmin()

    report = refresh.run(refresh.RefreshRequest(run_id="20"), data_dir=str(tmp_path),
                         store_factory=lambda: sdk_store(server), login=lambda: garmin)

    heart_days = [params["day"] for path, params in garmin.calls if path == "heart"]
    assert len(heart_days) == len(set(heart_days)), "General recent-night work fetched HR twice"
    assert not any(key.startswith("activities/") for key in server.objects)
    latest_keys = []
    for width in (7, 28, 30, 90, 365):
        first = (date.fromisoformat(DAY) - timedelta(days=width - 1)).isoformat()
        for channel in ("heart_rate", "hrv"):
            key = storage_key(normalize_args(start_date=first, end_date=DAY,
                                            period="custom", channel=channel))
            latest_keys.append(key)
            assert key in server.objects, "No activity changes prevented the latest rolling reference"
    recent = next(row for row in report["stages"] if row["stage"] == "recent_health")
    assert recent["baseline_refresh"]["selected_remaining"] == 0
    assert recent["baseline_refresh"]["products_written"] == 10
    assert report["status"] == "complete"
    assert any(key.startswith("summary/generations/v2/" + DAY.replace("-", "/") + "/")
               for key in server.objects)
    pending_before = json.loads(server.objects[QUEUE_KEY][0])["pending"]
    assert pending_before, "The current-night producer must retain older queued work"
    garmin.calls.clear()

    resumed = refresh.run(refresh.RefreshRequest(run_id="21"), data_dir=str(tmp_path),
                          store_factory=lambda: sdk_store(server), login=lambda: garmin)

    recent = next(row for row in resumed["stages"] if row["stage"] == "recent_health")
    assert recent["baseline_refresh"]["selected_remaining"] == 0
    assert recent["baseline_refresh"]["products_unchanged"] == 10
    assert resumed["status"] == "complete"
    assert all(key in server.objects for key in latest_keys)
    assert json.loads(server.objects[QUEUE_KEY][0])["pending"] == pending_before
    print(json.dumps({"synthetic_night_ledger": "general_second_cycle", "selected_remaining": 0,
        "stage_r2": recent["r2_sdk_operations"],
        "component": recent["baseline_refresh"]["component_operations"]}))


@pytest.mark.parametrize("case_id", ["travel", "dst-fallback", "new-year"])
def test_recent_night_keeps_garmin_wake_calendar_and_context(monkeypatch, case_id):
    from pipeline.native_night import NativeNightReader

    server, garmin = NightServer(), Garmin(case_id)
    day = garmin.case["date"]
    clock(monkeypatch, day)
    store = sdk_store(server)

    result = latest_night.run(run_id="30", wake_date=day, store=store, garmin=garmin)

    night = NativeNightReader(store, timezone="Europe/Oslo").night(day)
    assert night["wake_date"] == day
    assert night["night_of"] == garmin.case["expected"]["night_of"]
    hr_days = {value for kind, value in garmin.calls if kind == "heart_rate"}
    assert hr_days == set(night["channels"]["heart_rate"]["source_dates"])
    assert result["baseline_refresh"]["selected_remaining"] == 0


def test_genuine_pending_hr_retries_only_hr_in_a_later_normal_scheduled_job(monkeypatch):
    clock(monkeypatch)
    server, garmin = NightServer(), Garmin()
    store = sdk_store(server)
    for day in ("2026-09-29", DAY):
        garmin.hr[day] = {"calendarDate": day, "heartRateValues": []}
    first = latest_night.run(run_id="31", wake_date=DAY, store=store, garmin=garmin)
    assert first["status"] == "pending" and first["source_checked"] is True
    assert first["heart_rate_status"] == "garmin_not_ready"
    garmin.hr.clear()
    garmin.calls.clear()
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    store.put("summary/health_daily.csv", b"Date,Sleep Seconds,Weight KG\n", "text/csv")

    report = night_followup.run_command(health_detail_backfill.run,
        store_factory=lambda: store, login=lambda: garmin,
        now=datetime(2026, 9, 30, 7, tzinfo=timezone.utc))

    assert garmin.calls == [["heart_rate", "2026-09-29"], ["heart_rate", DAY]]
    assert report["night_followup"]["heart_rate"]["status"] == "stored"


@pytest.mark.parametrize("denial,error", [("denied", ClientError), ("unknown", TimeoutError)])
def test_hr_source_check_read_failure_stops_scheduled_job_without_refetch(monkeypatch, denial, error):
    clock(monkeypatch)
    server, garmin = NightServer(), Garmin()
    store = sdk_store(server)
    latest_night.run(run_id="32", wake_date=DAY, store=store, garmin=garmin)
    store.put("summary/health_daily.csv", b"Date,Sleep Seconds,Weight KG\n", "text/csv")
    before = copy.deepcopy(server.objects)
    server.denied_key = f"refresh/checks/v1/health/signals/{DAY}.json"
    server.denial = denial
    garmin.calls.clear()
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")

    with pytest.raises(error):
        night_followup.run_command(health_detail_backfill.run,
            store_factory=lambda: store, login=lambda: garmin,
            now=datetime(2026, 9, 30, 7, tzinfo=timezone.utc))

    assert garmin.calls == []
    assert server.objects == before


@pytest.mark.parametrize("module_name", [
    "health_detail_backfill", "hrv_backfill", "activity_backfill_scheduler", "activity_refresh",
])
def test_normal_scheduled_cli_imports_hr_and_all_ten_latest_products(monkeypatch, module_name):
    clock(monkeypatch)
    server, garmin = NightServer(), Garmin()
    store = sdk_store(server)
    store.put("summary/health_daily.csv",
              b"Date,Sleep Seconds,Weight KG,HRV Last Night Average\n2026-09-30,,,50\n", "text/csv")
    store.put("backfill/activities/plan-v2.json", json.dumps({
        "schema_version": 2, "status": "complete", "ranges": [],
    }).encode(), "application/json")
    module = importlib.import_module("pipeline." + module_name)
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    monkeypatch.setattr(sys, "argv", [module_name])
    monkeypatch.setattr(module, "R2Store", lambda: store)
    monkeypatch.setattr(module, "_login", lambda: garmin)
    monkeypatch.setattr(module, "datetime", latest_night.datetime)

    result = module.main()

    if module_name == "activity_refresh":
        assert result["activities_checked"] == 0 and not garmin.calls
        assert f"refresh/checks/v1/health/signals/{DAY}.json" not in server.objects
        return
    assert f"refresh/checks/v1/health/signals/{DAY}.json" in server.objects
    for width in (7, 28, 30, 90, 365):
        first = (date.fromisoformat(DAY) - timedelta(days=width - 1)).isoformat()
        for channel in ("heart_rate", "hrv"):
            assert storage_key(normalize_args(start_date=first, end_date=DAY,
                period="custom", channel=channel)) in server.objects


def test_normal_source_arrival_automatically_improves_existing_partial_rolling_products(
    monkeypatch, tmp_path,
):
    clock(monkeypatch)
    monkeypatch.setattr("pipeline.sources.garmin_health.time.sleep", lambda _: None)

    class ArrivingGarmin(GeneralGarmin):
        ready = False

        def get_heart_rates(self, day):
            if day == "2026-09-29" and not self.ready:
                self.calls.append(("heart", {"day": day}))
                return {"calendarDate": day, "heartRateValues": []}
            return super().get_heart_rates(day)

        def get_hrv_data(self, day):
            if day == "2026-09-29" and not self.ready:
                return {"hrvSummary": {"calendarDate": day}, "hrvReadings": []}
            return super().get_hrv_data(day)

    server, garmin = NightServer(), ArrivingGarmin()
    options = {"data_dir": str(tmp_path), "store_factory": lambda: sdk_store(server),
               "login": lambda: garmin}
    first = refresh.run(refresh.RefreshRequest(run_id="40"), **options)
    assert first["status"] == "partial"
    previous = {}
    for start in ("2026-09-03", "2026-09-01", "2026-07-03"):
        for channel in ("heart_rate", "hrv"):
            key = storage_key(normalize_args(start_date=start, end_date=DAY,
                period="custom", channel=channel))
            body = server.objects[key][0]
            assert json.loads(body)["contributing_nights"] == 2
            previous[key] = body
    unrelated = {key: body for key, (body, _) in server.objects.items()
        if "/baseline/" in key and json.loads(body)["args"]["end_date"] < "2026-09-26"}
    assert unrelated, "Ordinary calendar work must provide an unrelated stored-product control"
    server.puts.clear()
    garmin.ready = True

    second = refresh.run(refresh.RefreshRequest(run_id="41"), **options)

    history = [body for key, (body, _) in server.objects.items()
               if "/history/" in key and key.endswith("/product.json")]
    for key, old in previous.items():
        assert json.loads(server.objects[key][0])["contributing_nights"] == 3
        assert server.objects[key][0] != old and old in history
    assert not set(unrelated).intersection(server.puts)
    assert all(server.objects[key][0] == body for key, body in unrelated.items())
    recent = next(row for row in second["stages"] if row["stage"] == "recent_health")
    print(json.dumps({"synthetic_night_ledger": "automatic_partial_improvement",
        "products_improved": len(previous), "contribution_before": 2, "contribution_after": 3,
        "unrelated_products_unchanged": len(unrelated), "stage_r2": recent["r2_sdk_operations"]}))
