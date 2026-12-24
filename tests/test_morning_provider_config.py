"""Scheduled entry, real provider routing and storage, synthetic transports only."""

import gzip
import json
import os
import sys
from types import SimpleNamespace

import pytest
from test_garmin_personal import Response
from test_morning_source_plan import ACCOUNT, DAY, connections
from test_recent_night_production import clock

from pipeline import actions_receipt, refresh
from pipeline.actions_receipt_schema import validate_receipt
from pipeline.r2_store import R2Store
from scripts.benchmark_health_reuse import HealthClient

SETTING = "GARMIN_MORNING_SOURCES"
WEEKDAY = "0 8 * * 1-5"
WEEKEND = "0 10 * * 0,6"
HRV = f"health/hrv/2026/10/{DAY}.json"
SLEEP = f"health/sleep/v1/2026/10/{DAY}.json"


def settings(**changes):
    return {
        "GARMIN_ACCOUNT": ACCOUNT,
        "GARMINTOKENS": "{}",
        "GARMIN_PERSONAL_API_KEY": "synthetic-key",
        SETTING: '{"hrv_readings":"personal"}',
        **changes,
    }


def configured(values):
    from pipeline.morning_source_plan import configured_morning_plan

    return configured_morning_plan(values)


def test_absent_does_not_even_read_provider_settings():
    assert configured({"GARMIN_PROVIDER_FILE": "not-a-real-file"}) is None


@pytest.mark.parametrize(
    "raw",
    [
        "",
        " ",
        "null",
        "{}",
        "[]",
        '[["hrv_readings","personal"]]',
        '{"hrv_readings":"personal","hrv_readings":"legacy"}',
        '{"hrv_readings":"auto"}',
        '{"hrv_readings":"Personal"}',
        '{"hrv_readings":null}',
        '{"hrv_readings":false}',
        '{"hrv_readings":["personal"]}',
        '{"unknown":"legacy"}',
        '{"weight":"personal"}',
        '{"sleep_stages":"personal"}',
        '{"hrv_readings":"personal","sleep_stages":"personal"}',
        '{"heart_rate_readings":"personal"}' + " " * 4096,
        "synthetic-private",
    ],
)
def test_strict_input_without_echo(raw):
    with pytest.raises(ValueError) as exc:
        configured(settings(**{SETTING: raw}))
    assert "synthetic" not in str(exc.value)


@pytest.mark.parametrize(
    "changes",
    [
        {"GARMIN_ACCOUNT": ""},
        {"GARMIN_PROVIDER": "auto"},
        {"GARMINTOKENS": ""},
        {"GARMIN_PERSONAL_API_KEY": ""},
        {"GARMIN_PERSONAL_API_KEY": " "},
        {"GARMIN_PERSONAL_API_KEY_FILE": "synthetic-other"},
        {"GARMINTOKENS_FILE": "synthetic-other"},
    ],
)
def test_missing_or_ambiguous_selected_connection(changes):
    with pytest.raises(ValueError):
        configured(settings(**changes))


def test_metadata_default_is_frozen_and_files_are_lazy(tmp_path):
    path = tmp_path / "settings.json"
    path.write_text(json.dumps(dict(schema_version=1, provider="personal", account=ACCOUNT)))
    env = {
        "GARMIN_PROVIDER_FILE": str(path),
        "GARMINTOKENS_FILE": "not-opened",
        "GARMIN_PERSONAL_API_KEY_FILE": "also-not-opened",
        SETTING: '{"sleep_stages":"legacy"}',
    }
    plan = configured(env)
    with pytest.raises(ValueError):
        configured({**env, "GARMIN_ACCOUNT": "other"})
    with pytest.raises(ValueError):
        configured({**env, "GARMIN_PROVIDER": "legacy"})
    env[SETTING] = '{"hrv_readings":"legacy"}'
    path.write_text("invalid")
    assert [r.provider for r in plan.routes] == ["legacy", "personal", "personal"]
    assert ACCOUNT not in repr(plan) and "not-opened" not in repr(plan)


def test_unused_connection_is_not_required_or_opened():
    env = settings(
        GARMIN_PROVIDER="personal",
        GARMINTOKENS_FILE="unused",
        GARMIN_MORNING_SOURCES='{"heart_rate_readings":"personal"}',
    )
    plan = configured(env)
    assert all(r.provider == "personal" for r in plan.routes)
    assert not plan.routes[0].supported


@pytest.fixture
def morning(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    clock(monkeypatch, DAY)
    monkeypatch.setattr("pipeline.health_index_reconcile.datetime", refresh.datetime)
    for key in (
        "GARMIN_PROVIDER",
        "GARMIN_PROVIDER_FILE",
        "GARMINTOKENS_FILE",
        "GARMIN_PERSONAL_API_KEY_FILE",
        "SYNC_REQUEST_ID",
        "ACTIVITY_ONLY",
        "NIGHT_ONLY",
        "INCLUDE_GRANULAR",
        "LATEST_R2_ONLY",
        "HEALTH_START",
        "HEALTH_END",
        "BACKFILL_START_YEAR",
        "BACKFILL_END_YEAR",
        "GITHUB_STEP_SUMMARY",
    ):
        monkeypatch.delenv(key, raising=False)
    for key, value in settings(
        GITHUB_EVENT_NAME="schedule",
        REFRESH_EVENT="schedule",
        ACTIONS_CRON_EXPRESSION=WEEKDAY,
        GITHUB_RUN_ID="123",
        GITHUB_RUN_ATTEMPT="1",
        GITHUB_SHA="a" * 40,
    ).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(
        sys, "argv", ["refresh", "--workflow", "--diagnostics-file", "diagnostics.json"]
    )
    return HealthClient()


def store(client):
    return R2Store(client=client, bucket="synthetic-morning")


@pytest.mark.parametrize(
    "default,cron,overrides,pulse",
    [
        ("legacy", WEEKDAY, {"hrv_readings": "personal"}, "legacy"),
        ("personal", WEEKEND, {"sleep_stages": "legacy"}, "personal"),
        (
            "legacy",
            WEEKEND,
            {"hrv_readings": "personal", "heart_rate_readings": "personal"},
            "personal",
        ),
        (
            "personal",
            WEEKDAY,
            {"sleep_stages": "legacy", "heart_rate_readings": "legacy"},
            "legacy",
        ),
    ],
)
def test_workflow_to_bound_adapters(morning, monkeypatch, default, cron, overrides, pulse):
    monkeypatch.setenv("GARMIN_PROVIDER", default)
    monkeypatch.setenv("ACTIONS_CRON_EXPRESSION", cron)
    monkeypatch.setenv(SETTING, json.dumps(overrides))
    login, calls, http = connections(monkeypatch)
    report = refresh.main(store_factory=lambda: store(morning), login=login)
    assert [s["stage"] for s in report["stages"]] == ["latest_night", "health_indexes"]
    assert report["source_plan"]["failures"] == {}
    assert report["source_plan"]["login_attempts"] == 2
    assert report["source_plan"]["fitness_calls"] <= 9
    assert SLEEP in morning.objects
    assert (
        json.loads(gzip.decompress(morning.objects[HRV]["Body"]))["source_provider"] == "personal"
    )
    assert not http.rows
    assert any("dailyHeartRate" in path for _, path in calls) == (pulse == "legacy")
    assert any("dailyHeartRate" in path for _, path, _ in http.sent) == (pulse == "personal")
    assert not any("/hrv-service/" in path for _, path in calls)
    assert report["stages"][0]["garmin_connectapi_calls"] == sum(p == "legacy" for p, _ in calls)
    assert ACCOUNT not in json.dumps(report) and "synthetic-key" not in json.dumps(report)


def test_invalid_before_any_stage(morning, monkeypatch):
    monkeypatch.setenv(SETTING, "{}")

    def forbidden(*args, **kwargs):
        pytest.fail("must reject before storage and login")

    with pytest.raises(SystemExit) as exc:
        refresh.main(store_factory=forbidden, login=forbidden)
    assert exc.value.code != 0


def test_partial_receipt_and_resume(morning, monkeypatch, tmp_path):
    login, calls, http = connections(monkeypatch, expired=True)
    original = refresh.main
    monkeypatch.setattr(
        refresh, "main", lambda: original(store_factory=lambda: store(morning), login=login)
    )
    assert (
        actions_receipt.main(
            [
                "--workflow",
                "refresh.yml",
                "--receipt",
                "receipt.json",
                "--",
                "--workflow",
                "--diagnostics-file",
                "diagnostics.json",
            ]
        )
        == 0
    )
    assert (
        validate_receipt(json.loads((tmp_path / "receipt.json").read_bytes()))["data_outcome"]
        == "partial"
    )
    report = json.loads((tmp_path / "diagnostics.json").read_bytes())
    assert report["source_plan"]["failures"] == {"legacy": "auth_required"}
    assert calls.count(("login", "legacy")) == 1 and not http.rows
    assert SLEEP not in morning.objects and HRV in morning.objects
    assert not any(k.startswith("refresh/checks/v1/night/") for k in morning.objects)
    old = morning.objects[HRV]["Body"]
    login, _, _ = connections(monkeypatch)
    resumed = original(store_factory=lambda: store(morning), login=login)
    assert resumed["source_plan"]["failures"] == {} and SLEEP in morning.objects
    assert morning.objects[HRV]["Body"] == old


def test_mismatched_account_does_not_fall_back(morning, monkeypatch):
    login, calls, http = connections(monkeypatch, personal_account="other")
    report = refresh.main(store_factory=lambda: store(morning), login=login)
    assert report["status"] == "partial" and HRV not in morning.objects
    assert report["source_plan"]["failures"] == {"personal": "account_mismatch"}
    assert len(http.rows) == 1 and not any("/hrv-service/" in path for _, path in calls)
    assert not next(row for row in report["source_checks"] if row["scope"] == "hrv")["checked"]


def test_default_login_and_reused_night_do_not_refresh_source_time(morning, monkeypatch, tmp_path):
    # Keep the real default login, including both lazily selected credentials.
    from test_history_baseline_integration import sdk_store
    from test_recent_night_production import NightServer

    from pipeline.sources import garmin_personal

    server = NightServer()

    _, calls, http = connections(monkeypatch)
    monkeypatch.setenv("GARMIN_PROVIDER", "personal")
    monkeypatch.setenv(SETTING, '{"sleep_stages":"legacy"}')
    monkeypatch.delenv("GARMIN_PERSONAL_API_KEY")
    key = tmp_path / "synthetic-key"
    key.write_text("synthetic-key")
    monkeypatch.setenv("GARMIN_PERSONAL_API_KEY_FILE", str(key))
    original = http.request

    def send(method, url, **kwargs):
        if url.endswith("/dailyHeartRate"):
            day = kwargs["params"]["date"]
            http.sent.append((method, url, kwargs))
            stamp = 1792879500000 if day == DAY else 1792876500000
            return Response({"calendarDate": day, "heartRateValues": [[stamp, 51]]})
        return original(method, url, **kwargs)

    http.request = send
    monkeypatch.setattr(garmin_personal, "requests", SimpleNamespace(Session=lambda: http))

    def factory():
        # The configuration was frozen before the first storage operation.
        monkeypatch.setenv(SETTING, '{"sleep_stages":"personal"}')
        return sdk_store(server)

    first = refresh.main(store_factory=factory)
    assert first["source_plan"]["failures"] == {}
    assert first["source_plan"]["heart_rate_calls"] == 2
    assert first["status"] == "complete"
    assert not http.rows and len(http.sent) == 5
    assert not any("dailyHeartRate" in path for _, path in calls)
    old = {k: v for k, v in server.objects.items() if k.startswith("refresh/checks/v1/health/")}
    assert len(old) == 4
    before = list(calls), list(http.sent)
    monkeypatch.setenv(SETTING, '{"sleep_stages":"legacy"}')
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "2")
    again = refresh.main(store_factory=lambda: sdk_store(server))
    assert (calls, http.sent) == before
    assert again["source_plan"]["login_attempts"] == again["source_plan"]["fitness_calls"] == 0
    assert again["source_checks"] == [
        dict(scope="heart_rate", checked=False, checked_at=None, outcome="not_checked")
    ]
    assert all(server.objects[k] == v for k, v in old.items())


@pytest.mark.parametrize("event", ["workflow_dispatch", "workflow_run", ""])
def test_morning_config_rejects_inconsistent_trigger_before_inventory(morning, monkeypatch, event):
    monkeypatch.setenv("REFRESH_EVENT", event)
    with pytest.raises(SystemExit):
        refresh.main(store_factory=lambda: pytest.fail("ambiguous schedule entered storage"))


def test_manual_dispatch_with_morning_opt_in_is_rejected(morning, monkeypatch):
    monkeypatch.setenv("GITHUB_EVENT_NAME", "workflow_dispatch")
    monkeypatch.setenv("REFRESH_EVENT", "workflow_dispatch")
    monkeypatch.setenv("ACTIONS_CRON_EXPRESSION", "")
    with pytest.raises(SystemExit):
        refresh.main(store_factory=lambda: pytest.fail("manual dispatch entered storage"))


def test_other_schedules_do_not_consume_morning_configuration(morning, monkeypatch):
    monkeypatch.setenv(SETTING, "invalid")
    monkeypatch.setenv("ACTIONS_CRON_EXPRESSION", "15 3 * * *")

    class OrdinaryJob(BaseException):
        pass

    def ordinary():
        raise OrdinaryJob

    with pytest.raises(OrdinaryJob):
        refresh.run(
            refresh.RefreshRequest(scheduled=True),
            workflow_context=os.environ,
            store_factory=ordinary,
        )


def test_missing_configuration_preserves_zero_argument_login(morning, monkeypatch):
    monkeypatch.delenv(SETTING)
    login, calls, _ = connections(monkeypatch)
    from pipeline.sources.provider_config import selection

    report = refresh.main(
        store_factory=lambda: store(morning), login=lambda: login(chosen=selection(os.environ))
    )
    assert "source_plan" not in report and calls.count(("login", "legacy")) == 1
    assert any("/hrv-service/" in path for _, path in calls)
