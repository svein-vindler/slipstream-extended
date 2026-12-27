"""Exercise the exact Python selector in refresh.yml with synthetic runner files."""

import ast
import gzip
import json
import os
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
from test_morning_provider_config import HRV, SETTING, SLEEP, WEEKDAY, WEEKEND, store
from test_morning_provider_config import morning as morning
from test_morning_source_plan import ACCOUNT, connections

from pipeline import refresh
from pipeline.sources.provider_config import selection

WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/refresh.yml"
OPTION = "GARMIN_MORNING_HRV_PROVIDER"
KEY = "GARMIN_PERSONAL_API_KEY"
DISPATCH = "workflow_dispatch"


def account(selected, existing, morning_only, battery=""):
    """Evaluate only the actual account expression's string and boolean operations."""
    before, final = WORKFLOW.read_text().split("      - name: Run the shared bounded refresh pipeline")
    assert "GARMIN_MORNING_ACCOUNT" not in before
    line = final.split("          GARMIN_ACCOUNT: ${{ ")[1].split(" }}")[0]
    for name, value in {
        "steps.night_battery.outputs.provider": battery,
        "secrets.GARMIN_ACCOUNT": existing,
        "secrets.GARMIN_MORNING_ACCOUNT": morning_only,
        "steps.morning_hrv.outputs.personal": "true" if selected else "",
    }.items():
        line = line.replace(name, repr(value))

    def read(node):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value
        if isinstance(node, ast.Compare) and len(node.ops) == 1 and isinstance(node.ops[0], (ast.Eq, ast.NotEq)):
            return (read(node.left) == read(node.comparators[0])) == isinstance(node.ops[0], ast.Eq)
        if isinstance(node, ast.BoolOp) and len(node.values) == 2:
            a, b = map(read, node.values)
            return (a and b) if isinstance(node.op, ast.And) else (a or b)
        raise AssertionError("Unexpected account expression")

    return read(ast.parse(line.replace("&&", " and ").replace("||", " or "), mode="eval").body)


@pytest.mark.parametrize("selected", [True, False])
def test_morning_binding_cannot_override_account_or_leak_to_other_jobs(selected):
    assert account(selected, ACCOUNT, "other") == ACCOUNT
    assert account(selected, "", ACCOUNT) == (ACCOUNT if selected else "")
    assert account(selected, "", "") == ""
    for workflow in WORKFLOW.parent.glob("*.yml"):
        if workflow != WORKFLOW:
            text = workflow.read_text(encoding="utf-8")
            for line in text.splitlines():
                if "GARMIN_MORNING_ACCOUNT" in line:
                    mode = "migrating" if workflow.name == "connect-session-setup.yml" else "managed"
                    assert line == (
                        "          SLIPSTREAM_CONNECT_ACCOUNT: ${{ github.ref == 'refs/heads/main' && "
                        f"vars.SLIPSTREAM_CONNECT_MODE == '{mode}' && secrets.GARMIN_MORNING_ACCOUNT || '' }}}}"
                    )


def select(tmp_path, *, event="schedule", cron=WEEKDAY, option="personal", provider="legacy",
           rejected=False, **inputs):
    text = WORKFLOW.read_text(encoding="utf-8")
    before, final = text.split("      - name: Run the shared bounded refresh pipeline")
    assert KEY not in before
    assert (
        "          GARMIN_PERSONAL_API_KEY: ${{ (vars.GARMIN_PROVIDER == 'personal' || "
        "steps.morning_hrv.outputs.personal == 'true' || steps.night_battery.outputs.provider == 'personal') && secrets.GARMIN_PERSONAL_API_KEY || '' }}"
    ) in final
    assert text.count("secrets." + KEY) == 1
    assert text.count(SETTING) == 1
    assert text.index("pip install") < text.index("      - name: Select scheduled morning HRV")
    step = before.split("      - name: Select scheduled morning HRV")[1]
    header, code = step.split("        run: |\n")
    assert "id: morning_hrv" in header and "shell: python" in header
    assert "GARMIN_MORNING_HRV_PROVIDER: ${{ vars.GARMIN_MORNING_HRV_PROVIDER }}" in header
    assert "${{" not in code
    for name in ("latest_activity_only", "latest_night_only", "include_granular"):
        assert "inputs." + name in header and "inputs." + name in final
    env = {
        "GITHUB_EVENT_NAME": event, "ACTIONS_CRON_EXPRESSION": cron,
        "GARMIN_PROVIDER": provider, OPTION: option, **inputs,
        "GITHUB_OUTPUT": str(tmp_path / "output"), "GITHUB_ENV": str(tmp_path / "env"),
    }
    if os.name == "nt":
        env["SystemRoot"] = os.environ["SystemRoot"]
    result = subprocess.run(
        [sys.executable, "-I", "-B", "-c", textwrap.dedent(code)], cwd=tmp_path,
        env=env, capture_output=True, text=True, timeout=15,
    )
    assert result.returncode == int(rejected), result.stderr
    assert not result.stdout
    if rejected:
        assert result.stderr.strip() == "Invalid scheduled morning HRV configuration."
    output, route = (tmp_path / "output", tmp_path / "env")
    if not output.exists():
        assert not route.exists()
        return None
    assert not rejected and output.read_text() == "personal=true\n"
    assert route.read_text() == 'GARMIN_MORNING_SOURCES={"hrv_readings":"personal"}\n'
    return route.read_text().strip().split("=", 1)[1]


@pytest.mark.parametrize("cron", [WEEKDAY, WEEKEND])
def test_selected_workflow_reaches_morning(morning, monkeypatch, tmp_path, cron):
    monkeypatch.delenv(SETTING)
    monkeypatch.setenv("ACTIONS_CRON_EXPRESSION", cron)
    route = select(tmp_path, cron=cron)
    monkeypatch.setenv(SETTING, route)
    monkeypatch.setenv("GARMIN_ACCOUNT", account(route, "", ACCOUNT))
    login, calls, http = connections(monkeypatch)
    report = refresh.main(store_factory=lambda: store(morning), login=login)
    assert report["source_plan"]["failures"] == {} and not http.rows
    assert SLEEP in morning.objects
    assert json.loads(gzip.decompress(morning.objects[HRV]["Body"]))["source_provider"] == "personal"
    assert any("dailyHeartRate" in path for _, path in calls)
    assert not any("/hrv-service/" in path for _, path in calls)


@pytest.mark.parametrize("provider", ["legacy", "personal"])
def test_off_keeps_single_login(morning, monkeypatch, tmp_path, provider):
    assert select(tmp_path, provider=provider, option="") is None
    monkeypatch.delenv(SETTING)
    monkeypatch.setenv("GARMIN_PROVIDER", provider)
    monkeypatch.delenv(KEY if provider == "legacy" else "GARMINTOKENS")
    login, calls, _ = connections(monkeypatch)
    report = refresh.main(
        store_factory=lambda: store(morning), login=lambda: login(chosen=selection(os.environ))
    )
    assert "source_plan" not in report
    assert [p for kind, p in calls if kind == "login"] == [provider]


@pytest.mark.parametrize("changes", [
    {"event": DISPATCH, "cron": ""}, {"event": DISPATCH}, {"event": "workflow_run"},
    {"cron": "15 3 * * *"}, {"cron": ""}, {"cron": "0 8 * * *"},
    {"event": DISPATCH, "cron": "", "option": "invalid"},
    {"option": "", "INCLUDE_GRANULAR": "true"},
])
def test_no_extra_access(tmp_path, changes):
    assert select(tmp_path, **changes) is None


@pytest.mark.parametrize("changes", [
    {"option": "Personal"}, {"option": "legacy"}, {"option": " "},
    {"option": "personal\nOTHER=bad"}, {"provider": "personal"}, {"provider": "unknown"},
    {"ACTIVITY_ONLY": "true"}, {"NIGHT_ONLY": "true"}, {"INCLUDE_GRANULAR": "true"},
    {"LATEST_R2_ONLY": "true"}, {"LATEST_NEW_ACTIVITY_EXPECTED": "false"},
    *[{key: "x"} for key in (
        "HEALTH_START", "HEALTH_END", "BACKFILL_START_YEAR", "BACKFILL_END_YEAR",
        "SYNC_REQUEST_ID", "LATEST_WAKE_DATE", "LATEST_ACTIVITY_ID", "LATEST_EXPECTED_DATE",
    )],
])
def test_reject_ambiguous_morning_before_key(tmp_path, changes):
    assert select(tmp_path, rejected=True, **changes) is None


@pytest.mark.parametrize("key,value", [
    (KEY, ""), ("GARMINTOKENS", ""), ("GARMIN_ACCOUNT", ""), ("GARMIN_ACCOUNT", "bad/account"),
])
def test_missing_connection_stops_before_storage_or_login(morning, monkeypatch, tmp_path, key, value):
    monkeypatch.setenv(SETTING, select(tmp_path))
    monkeypatch.setenv(key, account(True, "", value) if key == "GARMIN_ACCOUNT" else value)

    def forbidden(*args, **kwargs):
        pytest.fail("invalid configuration reached storage or login")

    with pytest.raises(SystemExit) as exc:
        refresh.main(store_factory=forbidden, login=forbidden)
    assert exc.value.code != 0
