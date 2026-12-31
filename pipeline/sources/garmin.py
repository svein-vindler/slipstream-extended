"""Garmin Connect source adapter (via the python-garminconnect library).

Resumes from a serialized session token (GARMINTOKENS) so no password is ever
stored. Mint the token once with scripts/garmin_login.py.
"""

from __future__ import annotations

import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from ..schema import (
    Activity,
    activity_local_date,
    activity_metric,
    activity_text,
    canonical_sport,
)


def _new_connect():
    from garminconnect import Garmin

    return Garmin()


def _login(*, env=None, chosen=None, identity_diagnostic=False):
    # Freeze the choice once; only the selected credential source is read.
    from .provider_config import ProviderSelection, selection
    if chosen is not None and env is not None and (
        "GARMIN_CONNECT_SESSION" in env or getattr(chosen, "managed", False)
    ):
        raise ValueError("Choose one source for the managed selection.")
    chosen = selection(os.environ if env is None else env) if chosen is None else chosen
    if not isinstance(chosen, ProviderSelection) or chosen.provider not in {"legacy", "personal"}:
        raise ValueError("Invalid Garmin provider selection.")
    if chosen.managed:
        if identity_diagnostic:
            raise ValueError("Managed Connect cannot run provider diagnostics.")
        from .owner_adapter import managed_login

        return managed_login(chosen.account)
    credential = chosen.credential()
    if chosen.provider == "personal":
        from .garmin_personal import PersonalGarmin
        return PersonalGarmin(credential, expected_account=chosen.account)

    from garminconnect import Garmin

    from .garmin_readonly import ReadOnlyGarmin

    g = Garmin()
    read_only = ReadOnlyGarmin(g, track_provider=chosen.account is not None)  # Install the policy before any API request.
    if identity_diagnostic:
        import json

        from .provider_diagnostic import LegacyDiagnostic

        # The selected *_FILE loader already returned its contents. Never pass a
        # tokenstore path to this diagnostic, so the SDK cannot persist tokens.
        if not isinstance(json.loads(credential), dict):
            raise ValueError("Serialized legacy session required.")
        with LegacyDiagnostic(g):
            g.login(credential)
    else:
        g.login(credential)
    if chosen.account is not None and g.display_name != chosen.account:
        raise ValueError("Garmin account does not match GARMIN_ACCOUNT.")
    return read_only


def _history_login(chosen, install, install_auth, *, dated=None):
    """Internal dated-history connection; never returned through the read facade.

    The separate operator port installs its physical date/verb guard on both
    sessions and the separate CFFI/auth POST before any SDK login call.
    """
    from garminconnect import Garmin

    from .provider_config import ProviderSelection

    if (
        not isinstance(chosen, ProviderSelection)
        or chosen.managed != (dated is not None)
        or chosen.provider != "legacy"
        or not chosen.account
    ):
        raise ValueError("Bound legacy history account required.")
    if chosen.managed:
        from ..history_source import HistorySource
        from .history_owner import require_history_owner

        if (
            type(dated) is not HistorySource
            or dated.chosen is not chosen
            or dated._dated is None
            or install != dated._install
            or install_auth != dated._install_auth
        ):
            raise ValueError("Dated history guard required.")
        owner = require_history_owner(chosen.account)
    sdk = Garmin()
    install(sdk.client._api_session)
    install(sdk.client.cs)
    install_auth(sdk.client)
    import json

    if chosen.managed:
        credential = dated._dated.attach(owner, sdk.client)
        # No outer SDK retries or path logging on this one-shot port.
        sdk.connectapi = sdk.client.connectapi
    else:
        credential = chosen.credential()
        if not isinstance(json.loads(credential), dict):
            raise ValueError("Serialized legacy session required.")
    sdk.login(credential)
    if sdk.display_name != chosen.account:
        raise ValueError("Garmin account mismatch.")
    return sdk


def _parse_start(raw: dict) -> datetime | None:
    # GMT is an explicit source clock; a naive local timestamp is never used here.
    value = raw.get("startTimeGMT")
    if not isinstance(value, str) or not ("T" in value or " " in value):
        return None
    try:
        instant = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if instant.tzinfo is None:
            instant = instant.replace(tzinfo=UTC)
        return instant.astimezone(UTC)
    except ValueError:
        return None


def _download_track(g, activity_id, data_dir: str) -> str | None:
    rel = f"tracks/garmin-{activity_id}.gpx"
    if Path(data_dir, rel).exists():
        return rel  # already have it - refreshes stay incremental
    try:
        from garminconnect import Garmin
        data = g.download_activity(activity_id, dl_fmt=Garmin.ActivityDownloadFormat.GPX)
        Path(data_dir, rel).write_bytes(data)
        return rel
    except Exception:
        return None


def activity_from_summary(raw: dict, *, track_file: str | None = None) -> Activity:
    """Map an already fetched Garmin list entry to the shared summary row."""
    kind = raw.get("activityType")
    type_key = activity_text(kind.get("typeKey")) if isinstance(kind, dict) else None
    distance = activity_metric(raw.get("distance"))
    elapsed = activity_metric(raw.get("duration"))
    moving = activity_metric(raw.get("movingDuration"))
    moving_fallback = moving is None and elapsed is not None
    if moving is None:
        moving = elapsed
    power = activity_metric(raw.get("avgPower"))
    if power is None:
        power = activity_metric(raw.get("averagePower"))
    local_date = activity_local_date(raw.get("startTimeLocal"))
    return Activity(
        source="garmin",
        source_id=str(raw.get("activityId")),
        start=_parse_start(raw),
        sport=canonical_sport(type_key),
        raw_sport=type_key,
        name=activity_text(raw.get("activityName")),
        distance_km=(distance / 1000.0) if distance is not None else None,
        moving_s=int(moving) if moving is not None else None,
        moving_s_is_elapsed_fallback=moving_fallback,
        elapsed_s=int(elapsed) if elapsed is not None else None,
        elevation_gain_m=activity_metric(raw.get("elevationGain")),
        avg_hr=activity_metric(raw.get("averageHR")),
        max_hr=activity_metric(raw.get("maxHR")),
        avg_watts=power,
        calories=activity_metric(raw.get("calories")),
        track_file=track_file,
        local_start_date=local_date,
        local_start_time=raw.get("startTimeLocal") if local_date is not None else None,
    )


def fetch(
    days_back: int = 30,
    download_tracks: bool = False,
    data_dir: str = "data",
    *,
    client=None,
    end_date: date | None = None,
) -> list[Activity]:
    g = client or _login()
    requested_end = end_date or date.today()
    start = (requested_end - timedelta(days=days_back)).isoformat()
    raw_list = g.get_activities_by_date(start, requested_end.isoformat())

    return [
        activity_from_summary(raw, track_file=(
            _download_track(g, raw.get("activityId"), data_dir) if download_tracks else None
        ))
        for raw in raw_list
    ]
