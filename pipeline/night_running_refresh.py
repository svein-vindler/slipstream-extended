"""Complete a bounded set of recent running imports after the night refresh."""

from __future__ import annotations

from datetime import date, timedelta
from gzip import BadGzipFile, GzipFile
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from zlib import error as ZlibError

from garminconnect.exceptions import GarminConnectNotFoundError

from .coach import select_profile
from .coach_backfill import (
    PROFILE_PREFIX,
    _activity_context_key,
    _bulk_selection_proof,
    _profiles,
    run_one,
)
from .granular import activity_prefix, activity_type
from .granular_export import InvalidActivityArtifact, activity_artifact_keys, export_activity
from .manual_activity_refresh import _coach_metadata, _complete_activity_details, _rows
from .output_privacy import log_report
from .schema import activity_calendar_years, activity_local_date, canonical_sport
from .sources.provider_capabilities import capabilities_for

MAX_PREFIXES = 20
MAX_PENDING_RUNS = 5
MAX_KEYS_PER_ACTIVITY = 128


class _SelectionReads:
    """Give the existing validator only listed, revision-bound JSON objects."""

    def __init__(self, store, revisions):
        self.store = store
        self.revisions = revisions

    def get(self, key):
        observed = self.revisions[key]
        if key.endswith("/latest-ready.json"):
            max_stored, max_decoded = 64 * 1024, 64 * 1024
        elif "/context/v1/" in key:
            max_stored, max_decoded = 256 * 1024, 512 * 1024
        else:
            max_stored, max_decoded = 8 * 1024**2, 32 * 1024**2
        size = observed["size"]
        if not 0 < size <= max_stored:
            raise ValueError("Stored selection object exceeds its read bound")
        snapshot = self.store.get_snapshot(key, max_bytes=size)
        if len(snapshot.data) != size or snapshot.revision != observed["revision"]:
            raise ValueError("Stored selection object changed after inventory")
        data = snapshot.data
        if data.startswith(b"\x1f\x8b"):
            try:
                with GzipFile(fileobj=BytesIO(data)) as reader:
                    data = reader.read(max_decoded + 1)
            except (BadGzipFile, EOFError, ZlibError) as exc:
                raise ValueError("Stored selection object is not valid gzip") from exc
            if data.startswith(b"\x1f\x8b"):
                raise ValueError("Stored selection object contains nested gzip")
        if len(data) > max_decoded:
            raise ValueError("Decoded selection object exceeds its read bound")
        return data


def _selection_retained(store, activity, profiles, revisions, required):
    for year in activity_calendar_years(activity["date"])[1:]:
        alias = f"activities/{year}/{activity['id']}/context/v1/"
        revisions.update(store.list_revisions_bounded(alias, max_keys=MAX_KEYS_PER_ACTIVITY))
    keys = set(revisions)
    status, _ = _bulk_selection_proof(
        _SelectionReads(store, revisions), activity, select_profile(profiles, activity["date"]), required,
        {key: value["revision"].strip('"') for key, value in revisions.items()}, keys,
        _activity_context_key(keys, activity), None, profiles,
    )
    return status == "retained"


def run(*, summary: Path, store, garmin, today: date) -> dict:
    first_day = (today - timedelta(days=2)).isoformat()
    last_day = today.isoformat()
    candidates = {}
    for row in _rows(summary):
        day = activity_local_date(row.get("Activity Local Date"))
        activity_id = row["Activity ID"].removeprefix("garmin-")
        if (day and first_day <= day <= last_day
                and canonical_sport(row.get("Activity Type")) == "run"
                and activity_id.isascii() and activity_id.isdigit() and len(activity_id) <= 20):
            candidates.setdefault(activity_id, (day, row))
    recent = sorted(candidates.items(), key=lambda item: (item[1][0], item[1][1].get("Activity Date", "")),
                    reverse=True)
    checked = attempted = ready = reused = held = 0
    profiles = None
    with TemporaryDirectory(dir=summary.parent) as output:
        for activity_id, (day, row) in recent[:MAX_PREFIXES]:
            raw_sport = row.get("Raw Sport") or row["Activity Type"]
            if canonical_sport(raw_sport) != "run":
                checked += 1
                held += 1
                continue
            activity = _complete_activity_details(
                {"activityId": activity_id, "activityType": {"typeKey": raw_sport}}, row)
            prefix = activity_prefix(activity)
            revisions = store.list_revisions_bounded(f"{prefix}/", max_keys=MAX_KEYS_PER_ACTIVITY)
            keys = set(revisions)
            fit, decoded, tcx, endurance = activity_artifact_keys(activity)
            missing = {fit, decoded, tcx, endurance} - keys
            pointer_key = f"{prefix}/coach-input/v1/latest-ready.json"
            if pointer_key in keys:
                checked += 1
                if profiles is None:
                    profiles = _profiles(store, keys=set(store.list_revisions_bounded(PROFILE_PREFIX, max_keys=100)))
                metadata = _coach_metadata(activity, row, store)
                if not missing and _selection_retained(store, metadata, profiles, revisions,
                                                       [decoded, endurance, tcx]):
                    reused += 1
                else:
                    held += 1
                continue
            # A derived product alone cannot authorize joining it to a new raw export.
            if (fit in missing and decoded in keys) or (tcx in missing and endurance in keys):
                checked += 1
                held += 1
                continue
            if attempted == MAX_PENDING_RUNS:
                break
            checked += 1
            attempted += 1
            if missing:
                if not capabilities_for(garmin)["activity_detail"]:
                    continue
                try:
                    source = garmin.get_activity(activity_id)
                    if not isinstance(source, dict):
                        continue
                    explicit_sport = activity_type(source)
                    if explicit_sport and canonical_sport(explicit_sport) != "run":
                        continue
                    activity = _complete_activity_details(source, row)
                    if (canonical_sport(activity_type(activity)) != "run"
                            or activity_local_date(activity.get("startTimeLocal")) != day):
                        continue
                    exported = export_activity(activity, garmin, store, Path(output),
                                               existing_keys=keys, create_only=True)
                except (GarminConnectNotFoundError, InvalidActivityArtifact):
                    # One activity is pending. Storage, account and transport errors still stop.
                    continue
                if exported["status"] == "unsupported":
                    continue
            metadata = _coach_metadata(activity, row, store)
            if metadata is not None:
                outcome = run_one(activity=metadata, store=store)
                ready += activity_id in outcome.get("processed_sources", {})
    deferred = len(recent) - checked
    pending = attempted - ready + held
    report = {"schema_version": 1, "status": "partial" if pending or deferred else "complete",
              "checked_activity_count": checked, "completed_activities": ready,
              "already_current_activities": reused, "blocked_activity_count": pending,
              "remaining_candidate_count": deferred}
    log_report("night_running_refresh", report)
    return report
