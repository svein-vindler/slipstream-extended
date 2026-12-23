"""Explicit morning routing uses bound adapters and one synthetic store."""
import gzip
import json
import socket
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest
from garminconnect import Garmin
from test_garmin_personal import Response, authenticated
from test_recent_night_production import clock

from pipeline.night_followup import run_morning
from pipeline.r2_store import R2Store
from pipeline.sources.garmin import _login
from pipeline.sources.garmin_personal import PersonalGarmin
from pipeline.sources.provider_config import selection
from scripts.benchmark_health_reuse import HealthClient

DAY = "2026-10-25"
ACCOUNT = "synthetic-account"
NOW = datetime(2026, 10, 25, 7, tzinfo=UTC)


def installed(provider, account=ACCOUNT):
    return selection({"GARMIN_PROVIDER": provider, "GARMIN_ACCOUNT": account,
                      "GARMINTOKENS": "{}", "GARMIN_PERSONAL_API_KEY": "synthetic-key"})


def plan(default="legacy", **overrides):
    from pipeline.morning_source_plan import morning_plan

    return morning_plan(installed(default), overrides,
                        alternate=installed("personal" if default == "legacy" else "legacy"))


def hrv():
    return {"hrvSummary": {"calendarDate": DAY, "lastNightAvg": 47},
            "hrvReadings": [{"readingTimeGMT": "2026-10-24T22:05:00", "hrvValue": 46}]}


def sleep():
    return {"dailySleepDTO": {"calendarDate": DAY, "sleepTimeSeconds": 25200,
                             "sleepStartTimestampGMT": "2026-10-24T22:00:00Z",
                             "sleepEndTimestampGMT": "2026-10-25T05:00:00Z"},
            "sleepLevels": [{"startGMT": "2026-10-24T22:00:00Z",
                             "endGMT": "2026-10-25T05:00:00Z", "activityLevel": 1}]}


@pytest.fixture
def environment(monkeypatch, tmp_path):
    clock(monkeypatch, DAY)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    monkeypatch.setenv("HEALTH_TIMEZONE", "Europe/Oslo")
    # No test is permitted to leave its synthetic SDK/HTTP transport.
    def forbidden(*args, **kwargs):
        raise AssertionError("Unexpected external network")
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)


def connections(monkeypatch, *, legacy_account=ACCOUNT, personal_account=ACCOUNT,
                expired=False, personal_status=200, sleep_pulse=False, pulse_status=200):
    """Real legacy login/facade and Personal adapter over synthetic transports."""
    calls = []
    sdk = Garmin(retry_attempts=0)
    monkeypatch.setattr(sdk.client, "get_api_headers", lambda: {})
    monkeypatch.setattr(sdk.client, "_refresh_session", lambda: pytest.fail("Unexpected auth replay"))

    def legacy_login(credential):
        calls.append(("login", "legacy"))
        if expired:
            import requests
            response = requests.Response()
            response.status_code = 401
            raise requests.HTTPError("private expired session", response=response)
        sdk.display_name = legacy_account

    def send(method, url, **kwargs):
        assert method == "GET" and kwargs["allow_redirects"] is False
        path = urlsplit(url).path
        calls.append(("legacy", path))
        if path.startswith("/wellness-service/wellness/dailySleepData/"):
            body = sleep()
            if sleep_pulse:
                body["sleepHeartRate"] = [{"startGMT": 1792879500000, "value": 55}]
        elif path == f"/hrv-service/hrv/{DAY}":
            body = hrv()
        elif path.startswith("/wellness-service/wellness/dailyHeartRate/"):
            day = kwargs.get("params", {}).get("date", DAY)
            body = {"calendarDate": day, "heartRateValues": []}
        else:
            raise AssertionError("Unexpected legacy route")
        return SimpleNamespace(status_code=200, content=b"synthetic", json=lambda: body)

    monkeypatch.setattr(sdk, "login", legacy_login)
    monkeypatch.setattr(sdk.client._api_session, "request", send)
    monkeypatch.setattr("garminconnect.Garmin", lambda: sdk)
    http = authenticated(("GET", f"/hrv-service/hrv/{DAY}", Response(hrv(), status=personal_status)),
                         account=personal_account)
    # Personal daily pulse uses fixed query dates; accept only that known route.
    request = http.request
    def personal_send(method, url, **kwargs):
        if urlsplit(url).path == "/wellness-service/wellness/dailyHeartRate":
            assert method == "GET" and kwargs["params"].keys() == {"date"}
            assert not http.rows
            http.sent.append((method, urlsplit(url).path, kwargs))
            return Response({"calendarDate": kwargs["params"]["date"], "heartRateValues": []},
                            status=pulse_status)
        return request(method, url, **kwargs)
    http.request = personal_send
    def login(*, chosen):
        if chosen.provider == "legacy":
            return _login(chosen=chosen)
        calls.append(("login", "personal"))
        return PersonalGarmin(chosen.credential(), expected_account=chosen.account, session=http)
    return login, calls, http


def run(chosen, login, storage):
    return run_morning(store=R2Store(client=storage, bucket="synthetic-morning"),
                       login=login, now=NOW, source_plan=chosen)


@pytest.mark.parametrize("default,overrides", [
    ("legacy", {"hrv_readings": "personal"}),
    ("personal", {"sleep_stages": "legacy"}),
    ("legacy", {"hrv_readings": "personal", "heart_rate_readings": "personal"}),
    ("personal", {"sleep_stages": "legacy", "heart_rate_readings": "legacy"}),
])
def test_real_morning_routes_each_product_and_preserves_provenance(environment, monkeypatch, default, overrides):
    login, calls, http = connections(monkeypatch)
    storage = HealthClient()
    result = run(plan(default, **overrides), login, storage)
    assert result["streams"]["sleep"]["days_ready"] == 1
    assert result["streams"]["hrv"]["days_ready"] == 1
    body = json.loads(gzip.decompress(storage.objects[f"health/hrv/2026/10/{DAY}.json"]["Body"]))
    assert body["source_provider"] == "personal" and body["readings"][0]["time_basis"] == "utc"
    assert f"health/sleep/v1/2026/10/{DAY}.json" in storage.objects
    assert not any(provider == "legacy" and "/hrv-service/" in path for provider, path in calls)
    assert not http.rows
    assert result["source_plan"]["failures"] == {}
    assert result["source_plan"]["fitness_calls"] <= 9
    pulse_provider = overrides.get("heart_rate_readings", default)
    assert any("dailyHeartRate" in path for source, path in calls) == (pulse_provider == "legacy")
    assert any("dailyHeartRate" in path for _, path, _ in http.sent) == (pulse_provider == "personal")


def test_expired_legacy_still_stores_personal_hrv_without_full_night(environment, monkeypatch):
    login, calls, http = connections(monkeypatch, expired=True)
    storage = HealthClient()
    result = run(plan(hrv_readings="personal"), login, storage)
    assert result["status"] == "partial"
    assert result["streams"]["hrv"]["days_ready"] == 1
    assert result["source_plan"]["failures"] == {"legacy": "auth_required"}
    assert calls.count(("login", "legacy")) == 1
    assert not any(key.startswith("health/sleep/") or key.startswith("refresh/checks/v1/night/")
                   for key in storage.objects)
    assert not http.rows
    assert ACCOUNT not in json.dumps(result) and "expired" not in json.dumps(result)


@pytest.mark.parametrize("provider", ["legacy", "personal"])
def test_wrong_actual_account_cannot_deliver_its_product(environment, monkeypatch, provider):
    login, calls, http = connections(monkeypatch, **{provider + "_account": "another-account"})
    storage = HealthClient()
    result = run(plan(hrv_readings="personal"), login, storage)
    forbidden = "health/sleep/" if provider == "legacy" else "health/hrv/"
    assert not any(key.startswith(forbidden) for key in storage.objects)
    assert not any(key.startswith("refresh/checks/v1/night/") for key in storage.objects)
    assert provider in result["source_plan"]["failures"]
    if provider == "legacy":
        assert not any(source == "legacy" for source, _ in calls)
    else:
        assert not any("/hrv-service/" in path for _, path, _ in http.sent)


def test_no_verified_connection_leaves_storage_untouched(environment, monkeypatch):
    login, calls, http = connections(monkeypatch, legacy_account="another-account",
                                     personal_account="another-account")
    storage = HealthClient()
    result = run(plan(hrv_readings="personal"), login, storage)
    assert result["status"] == "partial"
    assert set(result["source_plan"]["failures"]) == {"legacy", "personal"}
    assert storage.objects == {} and storage.writes == []
    assert not any(source == "legacy" for source, _ in calls)
    assert not any("/hrv-service/" in path for _, path, _ in http.sent)


def test_plan_is_frozen_and_rejects_unbound_unsupported_or_unknown_choices():
    from pipeline.morning_source_plan import morning_plan

    overrides = {"hrv_readings": "personal"}
    chosen = morning_plan(installed("legacy"), overrides, alternate=installed("personal"))
    overrides.clear()
    assert chosen.routes[1].provider == "personal"
    with pytest.raises(FrozenInstanceError):
        chosen.routes[0].provider = "personal"
    assert ACCOUNT not in repr(chosen) and "synthetic-key" not in repr(chosen)
    for changes, alternate in [({"sleep_stages": "personal"}, installed("personal")),
                               ({"hrv_readings": "personal"}, None),
                               ({"hrv_readings": "personal"}, installed("personal", "other")),
                               ({"unknown": "legacy"}, None)]:
        with pytest.raises(ValueError):
            morning_plan(installed("legacy"), changes, alternate=alternate)


@pytest.mark.parametrize("status", [401, 429, 500, "wrong-account"])
def test_failed_selected_personal_preserves_old_hrv_and_successful_check(environment, monkeypatch, status):
    storage = HealthClient()
    chosen = plan(hrv_readings="personal")
    login, _, _ = connections(monkeypatch, expired=True)
    run(chosen, login, storage)
    key = f"health/hrv/2026/10/{DAY}.json"
    receipt = f"refresh/checks/v1/health/hrv/{DAY}.json"
    old = {name: dict(storage.objects[name]) for name in (key, receipt)}
    storage.reset()
    login, calls, http = connections(monkeypatch, expired=True,
                                     personal_status=status if type(status) is int else 200,
                                     personal_account="another-account" if status == "wrong-account" else ACCOUNT)
    result = run(chosen, login, storage)
    assert result["status"] == "partial" and result["streams"]["hrv"]["source_errors"] == 1
    assert all(storage.objects[name] == value for name, value in old.items())
    assert not any(name in storage.writes for name in old)
    assert not any(name.startswith("refresh/checks/v1/night/") for name in storage.objects)
    assert calls.count(("login", "legacy")) == calls.count(("login", "personal")) == 1
    assert len(http.rows) == (1 if status == "wrong-account" else 0)


def test_partial_morning_can_resume_with_new_verified_connections(environment, monkeypatch):
    storage = HealthClient()
    chosen = plan(hrv_readings="personal")
    login, _, _ = connections(monkeypatch, expired=True)
    run(chosen, login, storage)
    key = f"health/hrv/2026/10/{DAY}.json"
    old = dict(storage.objects[key])
    login, _, http = connections(monkeypatch)
    result = run(chosen, login, storage)
    assert result["streams"]["sleep"]["days_ready"] == 1
    assert result["streams"]["hrv"]["days_ready"] == 1
    assert result["source_plan"]["failures"] == {} and storage.objects[key] == old
    assert not http.rows


def test_personal_default_never_opens_legacy_for_unsupported_sleep(environment, monkeypatch):
    login, calls, _ = connections(monkeypatch)
    storage = HealthClient()
    result = run(plan("personal"), login, storage)
    assert result["streams"]["sleep"]["status"] == "unsupported"
    assert ("login", "legacy") not in calls
    assert not any(key.startswith("health/sleep/") for key in storage.objects)


def test_selected_personal_pulse_does_not_use_legacy_sleep_pulse(environment, monkeypatch):
    login, _, _ = connections(monkeypatch, sleep_pulse=True)
    storage = HealthClient()
    result = run(plan(hrv_readings="personal", heart_rate_readings="personal"), login, storage)
    assert result["heart_rate"]["status"] == "garmin_not_ready"
    assert not result["heart_rate"].get("sleep_pulse_wake_dates")


def test_two_connections_share_one_logical_fitness_budget(environment, monkeypatch):
    from pipeline.morning_source_plan import MAX_FITNESS_CALLS, MorningSourceError, MorningSources

    login, calls, http = connections(monkeypatch)
    http.rows.extend([("GET", f"/hrv-service/hrv/{DAY}", Response(hrv()))] * 5)
    sources = MorningSources(plan(hrv_readings="personal"), login)
    for _ in range(3):
        sources.get_sleep_data(DAY)
    for _ in range(6):
        sources.get_hrv_data(DAY)
    before = (list(calls), list(http.sent))
    with pytest.raises(MorningSourceError) as error:
        sources.get_sleep_data(DAY)
    assert error.value.status == "budget_exhausted"
    assert sources.fitness_calls == MAX_FITNESS_CALLS == 9
    assert sources.login_attempts == 2 and (calls, http.sent) == before


def test_optin_does_not_hide_storage_failure(environment, monkeypatch):
    from pipeline.night_baseline_refresh import BaselineRefreshStop

    class BrokenStorage(HealthClient):
        def put_object(self, **kwargs):
            raise RuntimeError("synthetic unknown write")

    login, _, http = connections(monkeypatch)
    storage = BrokenStorage()
    with pytest.raises(BaselineRefreshStop):
        run(plan(hrv_readings="personal"), login, storage)
    assert not http.sent
    assert not any(key.startswith("refresh/checks/") for key in storage.objects)


def test_failed_connection_is_not_retried_for_its_other_product(environment, monkeypatch):
    login, calls, http = connections(monkeypatch, personal_status=401)
    storage = HealthClient()
    result = run(plan("personal", sleep_stages="legacy"), login, storage)
    assert calls.count(("login", "personal")) == 1 and len(http.sent) == 3
    assert result["heart_rate"]["status"] == "import_error"
    assert not any(key.startswith("refresh/checks/v1/health/hrv/")
                   or key.startswith("refresh/checks/v1/health/signals/")
                   or key.startswith("refresh/checks/v1/night/") for key in storage.objects)


@pytest.mark.parametrize("payload", [{"unexpected": True}, {
    "hrvSummary": {"calendarDate": "2026-10-24"},
    "hrvReadings": [{"readingTimeGMT": "2026-10-24T22:05:00", "hrvValue": 46}],
}])
def test_bad_selected_payload_never_publishes_hrv_or_full_check(environment, monkeypatch, payload):
    login, _, http = connections(monkeypatch)
    http.rows[-1] = ("GET", f"/hrv-service/hrv/{DAY}", Response(payload))
    storage = HealthClient()
    result = run(plan(hrv_readings="personal"), login, storage)
    assert result["streams"]["hrv"]["days_ready"] == 0 and result["status"] == "partial"
    assert not any(key.startswith("health/hrv/") or key.startswith("refresh/checks/v1/health/hrv/")
                   or key.startswith("refresh/checks/v1/night/") for key in storage.objects)


def test_normalizer_rejected_hrv_stops_later_personal_pulse_calls(environment, monkeypatch):
    login, _, http = connections(monkeypatch)
    payload = hrv()
    payload["hrvReadings"] = {"unexpected": "object"}
    http.rows[-1] = ("GET", f"/hrv-service/hrv/{DAY}", Response(payload))
    storage = HealthClient()
    result = run(plan(hrv_readings="personal", heart_rate_readings="personal"), login, storage)
    pulse_calls = [path for _, path, _ in http.sent if "dailyHeartRate" in path]
    assert pulse_calls == []
    assert result["source_plan"]["failures"] == {"personal": "invalid_response"}
    assert result["streams"]["sleep"]["days_ready"] == 1
    assert not any(key.startswith("health/hrv/") or key.startswith("refresh/checks/v1/health/signals/")
                   or key.startswith("refresh/checks/v1/night/") for key in storage.objects)


def test_normalizer_rejected_first_pulse_stops_later_source_calendar_calls(environment, monkeypatch):
    login, _, http = connections(monkeypatch)
    request = http.request
    def invalid_pulse(method, url, **kwargs):
        response = request(method, url, **kwargs)
        if "dailyHeartRate" in url:
            return Response({"calendarDate": kwargs["params"]["date"],
                             "heartRateValues": [[1792879500000, "invalid-value"]]})
        return response
    http.request = invalid_pulse
    storage = HealthClient()
    result = run(plan(hrv_readings="personal", heart_rate_readings="personal"), login, storage)
    pulse_days = [options["params"]["date"] for _, path, options in http.sent if "dailyHeartRate" in path]
    assert pulse_days == ["2026-10-24"]
    assert result["source_plan"]["failures"] == {"personal": "invalid_response"}
    assert result["streams"]["sleep"]["days_ready"] == result["streams"]["hrv"]["days_ready"] == 1
    assert not any(key.startswith("health/signals/") or key.startswith("refresh/checks/v1/health/signals/")
                   for key in storage.objects)


def test_known_pending_hrv_allows_the_selected_personal_pulse(environment, monkeypatch):
    login, _, http = connections(monkeypatch)
    payload = hrv()
    payload["hrvReadings"] = []
    http.rows[-1] = ("GET", f"/hrv-service/hrv/{DAY}", Response(payload))
    storage = HealthClient()
    result = run(plan(hrv_readings="personal", heart_rate_readings="personal"), login, storage)
    assert [options["params"]["date"] for _, path, options in http.sent
            if "dailyHeartRate" in path] == ["2026-10-24", "2026-10-25"]
    assert result["source_plan"]["failures"] == {}
    assert result["streams"]["hrv"]["days_not_ready"] == 1
    assert not any(key.startswith("refresh/checks/v1/health/hrv/")
                   or key.startswith("refresh/checks/v1/night/") for key in storage.objects)


def test_rejected_legacy_sleep_does_not_stop_verified_personal_hrv(environment, monkeypatch):
    payload = sleep()
    payload["sleepLevels"] = "invalid"
    monkeypatch.setitem(globals(), "sleep", lambda: payload)
    login, calls, http = connections(monkeypatch)
    storage = HealthClient()
    result = run(plan(hrv_readings="personal"), login, storage)
    assert result["source_plan"]["failures"] == {"legacy": "invalid_response"}
    assert result["streams"]["hrv"]["days_ready"] == 1
    assert not any("dailyHeartRate" in path for source, path in calls if source == "legacy")
    assert not http.rows
    assert not any(key.startswith("health/sleep/") or key.startswith("refresh/checks/v1/night/")
                   for key in storage.objects)
