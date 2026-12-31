"""Bound entry for trusted Actions jobs. No dynamic module or arbitrary command."""

from __future__ import annotations

import os
import re
import sys
from collections.abc import Callable

from .sources.provider_config import validate_account

_RECEIPTS = {
    "refresh": "refresh",
    "activity-refresh": "refresh",
    "scheduled-activity-backfill": "backfill",
    "scheduled-hrv-backfill": "backfill",
    "scheduled-health-detail-backfill": "backfill",
}
_DIRECT = {
    "activity_backfill": ("activity-backfill", "backfill"),
    "granular_export": ("granular-pilot", "pilot"),
}


def _backend():
    from . import connect_session

    return connect_session


def _require(ok):
    if not ok:
        raise ValueError("Unexpected session context")


def _number(name):
    value = os.environ[name]
    _require(re.fullmatch(r"[1-9][0-9]{0,18}", value) and int(value) < 2**63)
    return int(value)


def _context(name, slot, key, *, manual, repair=False):
    e = os.environ
    repo = e["GITHUB_REPOSITORY"]
    _require(re.fullmatch(r"[\w.-]+/[\w.-]+", repo, re.ASCII))
    sha = e["GITHUB_SHA"]
    _require(e["GITHUB_ACTIONS"] == "true" and e["GITHUB_REF"] == "refs/heads/main")
    _require(re.fullmatch("[0-9a-f]{40}", sha) and e["GITHUB_WORKFLOW_SHA"] == sha)
    _require(e["GITHUB_WORKFLOW_REF"] == f"{repo}/.github/workflows/{name}.yml@refs/heads/main")
    _require(e["GITHUB_RUN_ATTEMPT"] == "1" and e["GITHUB_JOB"] == slot)
    _require(
        e["GITHUB_EVENT_NAME"] == "workflow_dispatch"
        or (not manual and e["GITHUB_EVENT_NAME"] == "schedule")
    )
    _require(e.get("GARMIN_PROVIDER", "legacy") == "legacy")
    _require(
        not {"GARMIN_PROVIDER_FILE", "GARMIN_CONNECT_SESSION", "GARMINTOKENS_FILE"}.intersection(e)
    )
    if repair:
        _require(not key)
    else:
        _require(re.fullmatch(r"[A-Za-z0-9_-]{43}=", key))
    _number("GITHUB_RUN_ID")
    bound = e.pop("SLIPSTREAM_CONNECT_ACCOUNT", "")
    if bound:
        _require(not e.get("GARMIN_ACCOUNT") or e["GARMIN_ACCOUNT"] == bound)
        e["GARMIN_ACCOUNT"] = validate_account(bound)
    return dict(
        account=validate_account(e["GARMIN_ACCOUNT"]),
        key=key.encode("ascii"),
        repo=_number("GITHUB_REPOSITORY_ID"),
    )


def _route(module):
    if module == "actions_receipt":
        args = sys.argv[1:]
        _require(
            len(args) >= 5
            and args[0] == "--workflow"
            and args[2] == "--receipt"
            and args[4] == "--"
            and args[1].endswith(".yml")
        )
        name = args[1][:-4]
        return name, _RECEIPTS[name]
    return _DIRECT[module]


def _invoke(main):
    try:
        code = main()
    except SystemExit as exc:
        code = exc.code
    if code is None:
        return 0
    return code if type(code) is int and 0 <= code <= 255 else 1


def launch(module: str, main: Callable) -> int:
    """Leave ordinary invocations alone. Never fall back after a managed failure."""
    env = os.environ
    mode = env.pop("SLIPSTREAM_CONNECT_MODE", "")
    key = env.pop("SLIPSTREAM_CONNECT_KEY", "")
    if not mode and not key:
        return main()
    if (
        mode == "managed"
        and module == "provider_check"
        and not key
        and env.get("GARMIN_PROVIDER") == "personal"
        and not env.get("GARMINTOKENS")
    ):
        return main()
    try:
        _require(mode == "managed" and not env.pop("GARMINTOKENS", ""))
        name, slot = _route(module)
        repair = (
            name == "refresh"
            and env.get("LATEST_R2_ONLY") == "true"
            and env.get("ACTIVITY_ONLY") == "true"
            and sys.argv[6:] == ["--workflow"]
        )
        context = _context(name, slot, key, manual=module in _DIRECT or repair, repair=repair)
        env["GARMIN_CONNECT_SESSION"] = "managed"
        try:
            if repair:
                # Without a bound owner, Connect cannot be opened even by mistake.
                return _invoke(main)
            result, code = _backend().execute(
                **context, run=_number("GITHUB_RUN_ID"), job=name, entry=lambda: _invoke(main)
            )
        finally:
            env.pop("GARMIN_CONNECT_SESSION", None)
        if result == "blocked":
            print("Connect session unavailable. Check the run before retrying.", file=sys.stderr)
            return code if type(code) is int and 1 <= code <= 255 else 1
        _require(result in ("unused", "unchanged", "renewed") and type(code) is int)
    except Exception:
        print("Connect session unavailable. Check the run before retrying.", file=sys.stderr)
        return 1
    print(f"Connect session status: {result}")
    return code


def setup() -> int:
    """One-time setup, exclusive key change or read-only confirmation. Never call Garmin."""
    try:
        mode = os.environ.pop("SLIPSTREAM_CONNECT_MODE", "")
        key = os.environ.pop("SLIPSTREAM_CONNECT_KEY", "")
        raw = os.environ.pop("GARMINTOKENS", "")
        new_key = os.environ.pop("SLIPSTREAM_CONNECT_NEXT_KEY", "")
        _require(mode == "migrating")
        context = _context("connect-session-setup", "setup", key, manual=True)
        action = os.environ["SLIPSTREAM_SESSION_ACTION"]
        _require(action in ("provision", "confirm", "rotate", "verify-rotation"))
        _require(bool(raw) == (action in ("provision", "confirm")))
        _require(bool(new_key) == (action == "rotate"))
        _require(bool(os.environ.get("SLIPSTREAM_ROTATION_RUN")) == (action == "verify-rotation"))
        backend = _backend()
        if action == "rotate":
            _require(re.fullmatch(r"[A-Za-z0-9_-]{43}=", new_key))
            backend.rotate(**context, new_key=new_key.encode("ascii"), run=_number("GITHUB_RUN_ID"))
        elif action == "verify-rotation":
            backend.verify_rotation(**context, run=_number("SLIPSTREAM_ROTATION_RUN"))
        elif action == "provision":
            backend.provision(**context, raw=raw)
        else:
            backend.confirm(**context, raw=raw)
    except Exception:
        print("Session setup unavailable. Check storage before proceeding.", file=sys.stderr)
        return 1
    print("Connect session verified in storage.")
    return 0


if __name__ == "__main__":
    raise SystemExit(setup())
