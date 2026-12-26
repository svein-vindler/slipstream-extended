"""Scheduled one-curve routing from synthetic Actions input to the stored reader."""

import json
from pathlib import Path
from textwrap import dedent

import pytest
from test_battery_curve import ACCOUNT, DENSE, FIELD, SIX
from test_garmin_personal import Response, authenticated
from test_history_baseline_integration import sdk_store
from test_recent_night_production import GeneralGarmin, NightServer, clock

from pipeline import actions_receipt, refresh
from pipeline.native_night import NativeNightReader
from pipeline.sources.garmin_personal import PersonalGarmin

FLOW = Path(__file__).resolve().parents[1] / ".github/workflows/refresh.yml"
OPTION = "GARMIN_NIGHT_BATTERY_PROVIDER"
DAY = "2026-09-29"
CRON = "15 3 * * *"
PATH = "/wellness-service/wellness/bodyBattery/reports/daily"


def rows(points):
    return [{"date": DAY, FIELD: [[t - 86400000, v] for t, v in points], "charged": 12}]


def selector(tmp_path, monkeypatch, option, **changes):
    text = FLOW.read_text(encoding="utf-8")
    step = text.split("      - name: Select scheduled night battery\n")[1].split("      - name:")[0]
    header, code = step.split("        run: |\n")
    assert "id: night_battery" in header and "shell: python" in header
    assert OPTION + ": ${{ vars." + OPTION + " }}" in header and "${{" not in code
    out, env = tmp_path / "output", tmp_path / "env"
    with monkeypatch.context() as m:
        for k, v in {
            OPTION: option,
            "GITHUB_EVENT_NAME": "schedule",
            "ACTIONS_CRON_EXPRESSION": CRON,
            "GARMIN_PROVIDER": "legacy",
            "GITHUB_OUTPUT": str(out),
            "GITHUB_ENV": str(env),
            **changes,
        }.items():
            m.setenv(k, v)
        try:
            exec(dedent(code), {})
        except SystemExit as stop:
            if stop.code:
                raise
    if not out.exists():
        assert not env.exists()
        return None
    assert out.read_text() == "provider=" + option + "\n"
    assert env.read_text() == OPTION + "=" + option + "\n"
    return option


@pytest.fixture
def night(tmp_path, monkeypatch):
    clock(monkeypatch)
    monkeypatch.setattr("pipeline.sources.garmin_health.time.sleep", lambda _: None)
    for k, v in {
        "GITHUB_EVENT_NAME": "schedule",
        "REFRESH_EVENT": "schedule",
        "ACTIONS_CRON_EXPRESSION": CRON,
        "GITHUB_RUN_ID": "503",
        "GITHUB_RUN_ATTEMPT": "1",
        "GITHUB_SHA": "a" * 40,
        "TRAINING_READINESS_ENABLED": "false",
        "GARMIN_ACCOUNT": ACCOUNT,
        "GARMIN_PROVIDER": "legacy",
        "GARMINTOKENS": "synthetic",
        "GARMIN_PERSONAL_API_KEY": "synthetic-key",
    }.items():
        monkeypatch.setenv(k, v)
    server, legacy = NightServer(), GeneralGarmin()
    legacy.provider, legacy.account_identity = "legacy", ACCOUNT
    requests = []
    legacy.get_body_battery = lambda start, end: requests.append((start, end)) or rows(SIX)
    http = authenticated(("GET", PATH, Response(rows(DENSE))))

    def login(*, chosen=None):
        if chosen is None or chosen.provider == "legacy":
            return legacy
        return PersonalGarmin(chosen.credential(), expected_account=chosen.account, session=http)

    def store():
        return sdk_store(server)

    entry = refresh.main
    monkeypatch.setattr(refresh, "main", lambda: entry(store_factory=store, login=login))
    receipt, diagnostics = tmp_path / "receipt.json", tmp_path / "report.json"

    def run(option, run_id="503", *, fail=False):
        monkeypatch.setenv(OPTION, option)
        monkeypatch.setenv("GITHUB_RUN_ID", run_id)
        exit_code = actions_receipt.main(
            [
                "--workflow",
                "refresh.yml",
                "--receipt",
                str(receipt),
                "--",
                "--workflow",
                "--data-dir",
                str(tmp_path / "data"),
                "--diagnostics-file",
                str(diagnostics),
            ]
        )
        if fail:
            assert exit_code != 0
            assert json.loads(receipt.read_bytes())["data_outcome"] == "error"
            return
        assert exit_code == 0
        report = json.loads(diagnostics.read_bytes())
        assert json.loads(receipt.read_bytes())["data_outcome"] == report["status"]
        doc, _ = NativeNightReader(store()).source("signals", DAY)
        return report, doc["channels"]["body_battery"]

    return run, http, requests, server, legacy


def test_scheduled_personal_curve_and_same_run_resume(night, tmp_path, monkeypatch):
    run, http, requests, _, _ = night
    report, channel = run(selector(tmp_path, monkeypatch, "personal"))
    assert len(channel["readings"]) == 288 and channel["latest_curve_provider"] == "personal"
    assert len(requests) == 1 and len(http.sent) == 3
    assert report["battery_curve"]["status"] == "observed"
    assert report["battery_curve"]["reused"] is False
    assert report["battery_curve"]["day"] == DAY
    report, again = run("personal")
    assert report["battery_curve"]["reused"] and again == channel
    assert len(http.sent) == 3 and len(requests) == 2


@pytest.mark.parametrize(
    "event,cron",
    [
        ("schedule", "0 8 * * 1-5"),
        ("schedule", "0 10 * * 0,6"),
        ("workflow_dispatch", ""),
        ("workflow_dispatch", CRON),
    ],
)
def test_no_second_credential_on_other_jobs(tmp_path, monkeypatch, event, cron):
    assert (
        selector(
            tmp_path, monkeypatch, "personal", GITHUB_EVENT_NAME=event, ACTIONS_CRON_EXPRESSION=cron
        )
        is None
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"option": " "},
        {"option": "Personal"},
        {"option": "personal\nX=1"},
        {"option": "legacy"},
        {"GARMIN_PROVIDER": "personal"},
        {"NIGHT_ONLY": "true"},
        {"ACTIVITY_ONLY": "true"},
        {"INCLUDE_GRANULAR": "true"},
        {"HEALTH_START": DAY},
        {"BACKFILL_START_YEAR": "2026"},
        {"SYNC_REQUEST_ID": "1"},
        {"LATEST_R2_ONLY": "true"},
    ],
)
def test_ambiguous_night_fails_before_selecting_credentials(tmp_path, monkeypatch, changes):
    with pytest.raises(SystemExit, match="Invalid scheduled night battery"):
        selector(tmp_path, monkeypatch, **{"option": "personal", **changes})
    assert not (tmp_path / "output").exists() and not (tmp_path / "env").exists()


@pytest.mark.parametrize(
    "changes",
    [
        {OPTION: "automatic"},
        {"GARMIN_ACCOUNT": ""},
        {"GARMIN_PERSONAL_API_KEY": ""},
        {"GARMINTOKENS": ""},
        {"GARMIN_PROVIDER": "personal"},
        {"HEALTH_TIMEZONE": "UTC"},
        {"GARMIN_MORNING_SOURCES": "{}"},
        {"REFRESH_EVENT": "workflow_dispatch"},
        {"GITHUB_EVENT_NAME": "workflow_dispatch"},
        {"LATEST_NEW_ACTIVITY_EXPECTED": "false"},
        {"ACTIONS_CRON_EXPRESSION": "0 8 * * 1-5"},
        {"REFRESH_SCHEDULE_OWNER": "another"},
        {"REFRESH_SCHEDULED_MODE": "night"},
    ],
)
def test_invalid_route_rejected_without_storage_or_login(monkeypatch, changes):
    import os

    def denied(*args, **kwargs):
        pytest.fail("unexpected storage/login")

    for k, v in {
        OPTION: "personal",
        "GITHUB_EVENT_NAME": "schedule",
        "REFRESH_EVENT": "schedule",
        "ACTIONS_CRON_EXPRESSION": CRON,
        "GARMIN_PROVIDER": "legacy",
        "GARMIN_ACCOUNT": ACCOUNT,
        "GARMIN_PERSONAL_API_KEY": "synthetic-key",
        "GARMINTOKENS": "synthetic",
        "HEALTH_TIMEZONE": "Europe/Oslo",
        "GITHUB_RUN_ID": "503",
        **changes,
    }.items():
        monkeypatch.setenv(k, v)
    with pytest.raises(ValueError):
        refresh.run(
            refresh.RefreshRequest(scheduled=True, run_id="503"),
            workflow_context=os.environ,
            store_factory=denied,
            login=denied,
        )


def test_connect_return_uses_only_ordinary_range(night, monkeypatch, tmp_path):
    run, http, requests, _, legacy = night
    _, original = run("personal")
    monkeypatch.delenv("GARMIN_PERSONAL_API_KEY")
    report, preserved = run("", "504")
    assert preserved == original and "battery_curve" not in report
    legacy.get_body_battery = lambda first, last: (
        requests.append((first, last)) or rows([[SIX[0][0], 0]])
    )
    report, current = run("connect", "505")
    assert len(http.sent) == 3 and len(requests) == 3
    assert report["battery_curve"]["partial"] and current["latest_curve_provider"] == "connect"
    assert current["readings"][0]["value"] == 0
    assert current["readings"][1]["source_provider"] == "personal"
    assert len(current["readings"]) == 288


@pytest.mark.parametrize("which", ["personal", "connect"])
@pytest.mark.parametrize(
    "data,status",
    [
        ([], "absent"),
        (rows([]), "empty"),
        (rows([[SIX[0][0], None]]), "empty"),
        (rows([SIX[0], [SIX[0][0], None]]), "ambiguous"),
        (rows([SIX[0], [SIX[0][0], 9], [SIX[1][0], 0]]), "observed"),
    ],
)
def test_incomplete_is_preserved_and_receipted(night, which, data, status):
    run, http, requests, _, legacy = night
    _, prior = run("connect" if which == "personal" else "personal")
    if which == "personal":
        http.rows[-1] = ("GET", PATH, Response(data))
    else:
        legacy.get_body_battery = lambda first, last: data
    report, channel = run(which, "504")
    assert report["status"] == "partial" and report["battery_curve"]["partial"]
    assert report["battery_curve"]["status"] == status
    assert channel["readings"][0]["value"] == prior["readings"][0]["value"]
    if status == "observed":
        assert report["battery_curve"]["ambiguous_instants"] == 1
        assert any(p["value"] == 0 for p in channel["readings"])
    else:
        assert channel == prior
    again, same = run(which, "504")
    assert same == channel and len(http.sent) == 3
    assert again["battery_curve"]["reused"] and again["battery_curve"]["status"] == status


@pytest.mark.parametrize(
    "error", ["identity", "account", "date", "mixed", "twice", "denied", "offset"]
)
def test_unverified_personal_stops_without_replacing_signals(night, error):
    run, http, _, server, legacy = night
    run("connect")
    stored = {k: v for k, v in server.objects.items() if k.startswith("health/signals/")}
    value = rows(DENSE)
    if error == "identity":
        legacy.account_identity = "different"
    if error == "account":
        http.rows[1] = (*http.rows[1][:2], Response({"displayName": "different"}))
    if error == "date":
        value[0]["date"] = "2026-09-30"
    if error == "mixed":
        value[0]["summaryDate"] = "2026-09-30"
    if error == "twice":
        value += rows(DENSE)
    if error == "offset":
        value[0][FIELD][0][0] -= 1000
    http.rows[-1] = ("GET", PATH, Response(value, status=403 if error == "denied" else 200))
    run("personal", "504", fail=True)
    assert len(http.sent) == {"identity": 0, "account": 2}.get(error, 3)
    assert stored and all(server.objects[k] == v for k, v in stored.items())


@pytest.mark.parametrize("error", ["provider", "account", "day", "receipt", "channel"])
def test_invalid_resume_never_replays(night, monkeypatch, error):
    run, http, _, server, legacy = night
    run("personal")
    if error == "day":
        clock(monkeypatch, "2026-10-01")
    if error == "account":
        legacy.account_identity = "changed"
        monkeypatch.setenv("GARMIN_ACCOUNT", "changed")
    if error == "receipt":
        key = "refresh/checks/v1/night-battery/503.json"
        server.objects[key] = (b"{}", '"corrupt"')
    if error == "channel":
        run("connect", "504")
    run("connect" if error == "provider" else "personal", fail=True)
    assert len(http.sent) == 3


@pytest.mark.parametrize(
    "payload",
    [
        None,
        rows(SIX) * 2,
        [{"calendarDate": DAY, "date": "2026-09-30", FIELD: []}],
        [{"date": DAY, FIELD: [[SIX[0][0], 0]]}],
        [{"date": DAY, "error": "unknown", FIELD: []}],
    ],
)
def test_connect_return_rejects_unverified_range(night, payload):
    run, http, _, server, legacy = night
    run("personal")
    prior = dict(server.objects)
    legacy.get_body_battery = lambda first, last: payload
    run("connect", "504", fail=True)
    assert len(http.sent) == 3
    assert all(
        server.objects[key] == obj
        for key, obj in prior.items()
        if key.startswith("health/signals/")
    )
    assert "refresh/checks/v1/night-battery/504.json" not in server.objects


def test_empty_selector_never_selects_key(tmp_path, monkeypatch):
    assert selector(tmp_path, monkeypatch, "") is None


@pytest.mark.parametrize("provider", ["connect", "personal"])
def test_selected_secret_exposure_is_step_only(tmp_path, monkeypatch, provider):
    from test_morning_hrv_workflow import account

    assert selector(tmp_path, monkeypatch, provider) == provider
    assert account(False, ACCOUNT, "other", provider) == ACCOUNT
    assert account(False, "", ACCOUNT, provider) == ACCOUNT
    text = FLOW.read_text(encoding="utf-8")
    before, step = text.split("      - name: Run the shared bounded refresh pipeline")
    assert "GARMIN_PERSONAL_API_KEY" not in before
    assert (
        "steps.night_battery.outputs.provider == 'personal') && secrets.GARMIN_PERSONAL_API_KEY"
        in step
    )
    assert text.count("secrets.GARMIN_PERSONAL_API_KEY") == 1
    for workflow in FLOW.parent.glob("*.yml"):
        if workflow != FLOW:
            assert OPTION not in workflow.read_text(encoding="utf-8")


@pytest.mark.parametrize(
    "start,expected",
    [
        ("2026-03-29T22:15:00+00:00", "2026-03-29"),
        ("2026-10-25T23:15:00+00:00", "2026-10-25"),
    ],
)
def test_freeze_previous_oslo_day_across_dst(start, expected):
    from datetime import datetime

    from pipeline.night_battery import configure

    plan = configure(
        refresh.RefreshRequest(scheduled=True, run_id="503"),
        {
            OPTION: "connect",
            "GITHUB_EVENT_NAME": "schedule",
            "REFRESH_EVENT": "schedule",
            "ACTIONS_CRON_EXPRESSION": CRON,
            "HEALTH_TIMEZONE": "Europe/Oslo",
            "GARMIN_PROVIDER": "legacy",
            "GARMIN_ACCOUNT": ACCOUNT,
            "GARMINTOKENS": "synthetic",
            "GITHUB_RUN_ID": "503",
        },
        datetime.fromisoformat(start),
        scheduled_night=True,
    )
    assert plan.day == expected and plan.personal is None


def test_curve_read_unknown_stops_before_request(night):
    from pipeline.signal_series import signal_key

    run, http, _, server, _ = night
    server.denied_key, server.denial = signal_key(DAY), "unknown"
    run("personal", fail=True)
    assert not http.sent
    assert "refresh/checks/v1/night-battery/503.json" not in server.objects


@pytest.mark.parametrize("duplicate", ["displayName", "date", FIELD, "escaped"])
def test_duplicate_personal_keys_stop_before_replacement(night, duplicate):
    run, http, _, server, _ = night
    _, original = run("connect")
    from pipeline.signal_series import signal_key

    prior = server.objects[signal_key(DAY)]
    if duplicate == "displayName":
        payload = b'{"displayName":"another","displayName":"synthetic-account"}'
        http.rows[1] = (*http.rows[1][:2], Response(payload))
    else:
        shadow = {
            "date": b'"date":"2026-09-30"',
            FIELD: b'"bodyBatteryValuesArray":[]',
            "escaped": b'"\\u0064ate":"2026-09-30"',
        }[duplicate]
        payload = json.dumps(rows(DENSE)).encode().replace(b"[{", b"[{" + shadow + b",", 1)
        http.rows[-1] = ("GET", PATH, Response(payload))

    run("personal", "504", fail=True)
    assert len(http.sent) == (2 if duplicate == "displayName" else 3)
    assert server.objects[signal_key(DAY)] == prior
    doc, _ = NativeNightReader(sdk_store(server)).source("signals", DAY)
    assert doc["channels"]["body_battery"] == original
    assert "refresh/checks/v1/night-battery/504.json" not in server.objects


def test_night_verification_rejects_already_authenticated_client_without_another_send():
    from pipeline.sources.garmin_personal import PersonalSourceError

    session = authenticated()
    client = PersonalGarmin("synthetic-key", expected_account=ACCOUNT, session=session)
    assert client.verify_account() == client.verify_account() == ACCOUNT
    with pytest.raises(PersonalSourceError, match="schema_unverified"):
        client.verify_account(night_battery=True)
    with pytest.raises(PersonalSourceError):
        client.get_body_battery(DAY, DAY)
    assert len(session.sent) == 2
