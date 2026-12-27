"""The trusted hosted entry gates the existing fixed commands, including the setup path."""

import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from cryptography.fernet import Fernet

ROOT = Path(__file__).resolve().parents[1]
JOBS = {
    "activity-backfill": ("backfill", "activity_backfill"),
    "granular-pilot": ("pilot", "granular_export"),
    "refresh": ("refresh", "actions_receipt"),
    "activity-refresh": ("refresh", "actions_receipt"),
    "scheduled-activity-backfill": ("backfill", "actions_receipt"),
    "scheduled-hrv-backfill": ("backfill", "actions_receipt"),
    "scheduled-health-detail-backfill": ("backfill", "actions_receipt"),
}


def test_routing():
    from pipeline import connect_entry

    assert callable(connect_entry.launch)


@pytest.fixture
def job(monkeypatch):
    from pipeline import connect_entry as endpoint

    calls = []

    def execute(**kw):
        calls.append(kw)
        return "renewed", kw["entry"]()

    backend = SimpleNamespace(
        execute=execute,
        provision=lambda **kw: calls.append(kw),
        confirm=lambda **kw: calls.append(kw),
    )
    monkeypatch.setattr(endpoint, "_backend", lambda: backend)

    def select(name="refresh"):
        slot, module = JOBS.get(name, ("setup", "connect_entry"))
        env = dict(
            GITHUB_ACTIONS="true",
            GITHUB_REPOSITORY="example/sample",
            GITHUB_REPOSITORY_ID="42",
            GITHUB_REF="refs/heads/main",
            GITHUB_JOB=slot,
            GITHUB_RUN_ID="123",
            GITHUB_RUN_ATTEMPT="1",
            GITHUB_SHA="c" * 40,
            GITHUB_WORKFLOW_SHA="c" * 40,
            GITHUB_EVENT_NAME="workflow_dispatch",
            GITHUB_WORKFLOW_REF=f"example/sample/.github/workflows/{name}.yml@refs/heads/main",
            SLIPSTREAM_CONNECT_MODE="managed",
            SLIPSTREAM_CONNECT_KEY=Fernet.generate_key().decode(),
            GARMIN_PROVIDER="legacy",
            GARMIN_ACCOUNT="sample",
            GARMINTOKENS="",
        )
        monkeypatch.setattr(os, "environ", env)
        args = (
            ["--workflow", name + ".yml", "--receipt", "out.json", "--"]
            if module == "actions_receipt"
            else []
        )
        monkeypatch.setattr(sys, "argv", [module, *args])
        return module

    return endpoint, backend, calls, select


@pytest.mark.parametrize("name", JOBS)
def test_managed(job, name):
    ep, _, calls, select = job
    module = select(name)

    def run():
        assert os.environ["GARMIN_CONNECT_SESSION"] == "managed"
        assert "SLIPSTREAM_CONNECT_KEY" not in os.environ
        assert "GARMINTOKENS" not in os.environ
        return 0

    assert ep.launch(module, run) == 0
    assert "GARMIN_CONNECT_SESSION" not in os.environ
    assert (
        len(calls) == 1
        and calls[0]["repo"] == 42
        and calls[0]["job"] == name
        and calls[0]["run"] == 123
    )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("GITHUB_RUN_ATTEMPT", "2"),
        ("GITHUB_REF", "refs/heads/test"),
        ("GITHUB_RUN_ID", "-1"),
        ("GITHUB_EVENT_NAME", "pull_request"),
        ("GITHUB_WORKFLOW_SHA", "a" * 40),
        ("GITHUB_JOB", "other"),
        ("GITHUB_WORKFLOW_REF", "other"),
        ("GITHUB_ACTIONS", "false"),
        ("SLIPSTREAM_CONNECT_MODE", "migrating"),
        ("SLIPSTREAM_CONNECT_MODE", "MANAGED"),
        ("GARMINTOKENS", "secret"),
        ("GARMINTOKENS_FILE", ""),
        ("GARMIN_PROVIDER", "personal"),
        ("GARMIN_ACCOUNT", ""),
        ("GARMIN_CONNECT_SESSION", "managed"),
        ("SLIPSTREAM_CONNECT_KEY", ""),
        ("GITHUB_REPOSITORY_ID", "0"),
        ("GITHUB_SHA", "bad"),
        ("GARMIN_PROVIDER_FILE", "x"),
    ],
)
def test_reject(job, field, value):
    ep, _, calls, select = job
    module = select()
    os.environ[field] = value
    assert ep.launch(module, lambda: pytest.fail("entry")) != 0
    assert not calls


def test_wrong_receipt(job):
    ep, _, calls, select = job
    module = select()
    sys.argv[2] = "activity-refresh.yml"
    assert ep.launch(module, lambda: pytest.fail("entry")) != 0
    assert not calls


@pytest.mark.parametrize("result", [("prior", None), ("blocked", 0), ("other", 0)])
def test_held(job, result):
    ep, backend, _, select = job
    module = select()
    backend.execute = lambda **k: result
    assert ep.launch(module, lambda: 0) != 0


def test_legacy(job):
    ep, _, calls, select = job
    module = select()
    os.environ.clear()
    assert ep.launch(module, lambda: 7) == 7
    assert not calls


def test_diagnostic(job):
    ep, _, calls, select = job
    select()
    assert ep.launch("provider_check", lambda: pytest.fail("diagnostic")) != 0
    assert not calls


@pytest.mark.parametrize("action", ["provision", "confirm"])
def test_setup(job, action):
    ep, _, calls, select = job
    select("connect-session-setup")
    os.environ.update(
        SLIPSTREAM_CONNECT_MODE="migrating", SLIPSTREAM_SESSION_ACTION=action, GARMINTOKENS="test"
    )
    assert ep.setup() == 0
    assert len(calls) == 1 and calls[0]["raw"] == "test"
    assert "GARMINTOKENS" not in os.environ


@pytest.mark.parametrize("name", [*JOBS, "check-garmin-connection"])
def test_secret_scope(name):
    text = (ROOT / ".github/workflows" / (name + ".yml")).read_text()
    assert "SLIPSTREAM_CONNECT_MODE:" in text
    install = text.index("pip install")
    assert text.index("secrets.GARMINTOKENS") > install
    assert text.count("secrets.GARMINTOKENS") == 1
    assert "vars.SLIPSTREAM_CONNECT_MODE == ''" in text
    if name in JOBS:
        assert text.index("SLIPSTREAM_CONNECT_KEY:") > install
        assert "github.ref == 'refs/heads/main'" in text
    else:
        assert "SLIPSTREAM_CONNECT_KEY:" not in text


@pytest.mark.parametrize(("original", "expected"), [(0, 1), (2, 2), (130, 130)])
@pytest.mark.parametrize("name", ["refresh", "activity-backfill", "granular-pilot"])
def test_close_preserves_error(job, name, original, expected, capsys):
    ep, backend, _, select = job
    module = select(name)

    def blocked(**kw):
        return "blocked", kw["entry"]()

    backend.execute = blocked

    def entry():
        print("test receipt", original)
        raise SystemExit(original)

    assert ep.launch(module, entry) == expected
    result = capsys.readouterr()
    assert result.out == f"test receipt {original}\n"
    assert "unavailable" in result.err


@pytest.mark.parametrize("action", ["provision", "confirm"])
@pytest.mark.parametrize(
    ("field", "bad"),
    [
        ("GITHUB_RUN_ATTEMPT", "2"),
        ("GITHUB_EVENT_NAME", "schedule"),
        ("SLIPSTREAM_CONNECT_MODE", "managed"),
        ("SLIPSTREAM_SESSION_ACTION", "try"),
        ("GITHUB_REF", "refs/heads/fork"),
        ("GITHUB_JOB", "check"),
        ("GARMINTOKENS", ""),
        ("SLIPSTREAM_CONNECT_ACCOUNT", "different"),
    ],
)
def test_setup_rejects(job, action, field, bad):
    ep, _, calls, select = job
    select("connect-session-setup")
    os.environ.update(
        SLIPSTREAM_CONNECT_MODE="migrating", SLIPSTREAM_SESSION_ACTION=action, GARMINTOKENS="test"
    )
    os.environ[field] = bad
    assert ep.setup() == 1 and not calls


@pytest.mark.parametrize("account", ["", "sample", "other"])
def test_bound_account(job, account):
    ep, _, calls, select = job
    module = select()
    os.environ.update(GARMIN_ACCOUNT=account, SLIPSTREAM_CONNECT_ACCOUNT="sample")
    assert ep.launch(module, lambda: 0) == int(account == "other")
    if account == "other":
        assert not calls
    else:
        assert calls[0]["account"] == "sample"


def test_setup_only_on_main():
    text = (ROOT / ".github/workflows/connect-session-setup.yml").read_text()
    assert "  schedule:" not in text and "workflow_dispatch:" in text
    assert "group: garmin-sync\n  cancel-in-progress: false\n  queue: max" in text
    assert (
        "github.ref == 'refs/heads/main' && vars.SLIPSTREAM_CONNECT_MODE == 'migrating' && github.run_attempt == '1'"
        in text
    )
    assert text.count("secrets.SLIPSTREAM_CONNECT_KEY") == text.count("secrets.GARMINTOKENS") == 1
    assert text.index("secrets.") > text.index("pip install")
    assert "contents: read" in text and "write" not in text
    assert 'R2_MAX_WRITES_PER_RUN: "2"' in text
    assert text.strip().endswith("python -m pipeline.connect_entry")


def test_activity_repair_uses_no_session(job):
    ep, _, calls, select = job
    module = select()
    sys.argv.append("--workflow")
    os.environ.update(ACTIVITY_ONLY="true", LATEST_R2_ONLY="true", SLIPSTREAM_CONNECT_KEY="")

    def repair():
        assert (
            os.environ["GARMIN_CONNECT_SESSION"] == "managed" and "GARMINTOKENS" not in os.environ
        )
        return 0

    assert ep.launch(module, repair) == 0
    assert not calls
