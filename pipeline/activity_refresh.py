"""Detect and refresh changed recent Garmin activity artifacts in private R2."""

from __future__ import annotations

import json
import time
from contextlib import ExitStack
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from uuid import uuid4

from . import summary_publication
from .activity_backfill import is_job_stopping_error, is_supported_activity
from .granular import activity_prefix, activity_type, json_bytes, sha256
from .granular_export import activity_artifact_keys, export_activity
from .measurements import measured_component
from .output_privacy import SafeArgumentParser, log_report, safe_cli
from .r2_store import R2BudgetError, R2Store
from .sources.garmin import _login, activity_from_summary
from .writer import write_dataset

MAX_LOOKBACK_DAYS = 90
MAX_ACTIVITIES_PER_RUN = 50
MANIFEST_NAME = "source-manifest.v1.json"
FINGERPRINT_FIELDS = (
    "activityId",
    "activityUUID",
    "activityName",
    "description",
    "activityType",
    "eventType",
    "startTimeGMT",
    "startTimeLocal",
    "duration",
    "elapsedDuration",
    "movingDuration",
    "distance",
    "elevationGain",
    "averageHR",
    "maxHR",
    "calories",
    "avgPower",
    "averagePower",
    "manualActivity",
    "privacy",
    "updateTimestamp",
    "lastModifiedDate",
    "lastModifiedTime",
)


def manifest_key(activity: dict[str, Any]) -> str:
    return f"{activity_prefix(activity)}/{MANIFEST_NAME}"


def _hash(value: Any) -> str:
    return sha256(json_bytes(value))


def activity_fingerprint(activity: dict[str, Any]) -> str:
    """Hash stable Garmin metadata that changes after common activity edits."""
    return _hash({key: activity.get(key) for key in FINGERPRINT_FIELDS})


def exercise_sets_fingerprint(exercise_sets: Any) -> str | None:
    if not isinstance(exercise_sets, dict):
        return None
    return _hash(exercise_sets)


def _load_manifest(store: R2Store, key: str, existing_keys: set[str]):
    if key not in existing_keys:
        return None
    try:
        value = json.loads(store.get(key))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError(f"R2 activity source manifest is invalid: {key}") from exc
    if not isinstance(value, dict):
        raise ValueError(f"R2 activity source manifest must be an object: {key}")
    return value


@measured_component("activity_file_import")
def refresh_activity(
    activity: dict[str, Any],
    *,
    garmin,
    store: R2Store,
    existing_keys: set[str],
    output: Path,
    force: bool = False,
) -> dict[str, Any]:
    # The single-activity SDK endpoint returns source clocks in summaryDTO;
    # list responses expose them at the top level. Preserve explicit values.
    activity = dict(activity)
    source_summary = activity.get("summaryDTO")
    if isinstance(source_summary, dict):
        for field in ("startTimeLocal", "startTimeGMT"):
            if not activity.get(field) and source_summary.get(field):
                activity[field] = source_summary[field]
    activity_id = str(activity.get("activityId") or "")
    if not activity_id:
        raise ValueError("Activity has no Garmin activityId")
    if not is_supported_activity(activity):
        return {"id": activity_id, "status": "unsupported"}

    from .sources.provider_capabilities import unsupported_result
    unsupported = unsupported_result(garmin, "activity_detail")
    if unsupported is not None:
        return {"id": activity_id, **unsupported}

    exercise_sets = None
    if "strength" in activity_type(activity):
        exercise_sets = garmin.get_activity_exercise_sets(activity_id)

    key = manifest_key(activity)
    previous = _load_manifest(store, key, existing_keys)
    metadata_hash = activity_fingerprint(activity)
    sets_hash = exercise_sets_fingerprint(exercise_sets)
    artifacts_complete = all(
        artifact in existing_keys for artifact in activity_artifact_keys(activity)
    )
    changed = bool(
        previous
        and (
            previous.get("activity_fingerprint") != metadata_hash
            or previous.get("exercise_sets_fingerprint") != sets_hash
        )
    )

    if previous and not force and not changed and artifacts_complete:
        return {"id": activity_id, "status": "unchanged"}

    now = datetime.now(timezone.utc).isoformat()
    if previous is None and not force and artifacts_complete:
        manifest = {
            "schema_version": 1,
            "kind": "activity-source-manifest",
            "activity_id": activity_id,
            "activity_fingerprint": metadata_hash,
            "exercise_sets_fingerprint": sets_hash,
            "observed_at": now,
            "status": "baseline",
        }
        store.put(key, json_bytes(manifest), "application/json")
        existing_keys.add(key)
        return {"id": activity_id, "status": "baseline"}

    exported = export_activity(
        activity,
        garmin,
        store,
        output,
        existing_keys=existing_keys,
        force=True,
        exercise_sets=exercise_sets,
    )
    manifest = {
        "schema_version": 1,
        "kind": "activity-source-manifest",
        "activity_id": activity_id,
        "activity_fingerprint": metadata_hash,
        "exercise_sets_fingerprint": sets_hash,
        "observed_at": now,
        "status": "refreshed",
        "reason": "forced" if force else "source_changed" if changed else "missing_artifact",
        "files": exported.get("files", []),
    }
    store.put(key, json_bytes(manifest), "application/json")
    existing_keys.update(activity_artifact_keys(activity))
    existing_keys.add(key)
    return {"id": activity_id, "status": "refreshed", "reason": manifest["reason"]}


def _refresh_running_coach(activity, result, *, store, existing_keys):
    from .coach_backfill import run_one
    from .manual_activity_refresh import _coach_metadata
    from .schema import activity_metric, canonical_sport

    if result["status"] == "unsupported" or canonical_sport(activity_type(activity)) != "run":
        return
    source = dict(activity)
    summary = source.get("summaryDTO")
    summary = summary if isinstance(summary, dict) else {}
    for field in ("startTimeLocal", "startTimeGMT"):
        if not source.get(field) and summary.get(field):
            source[field] = summary[field]
    if not all(key in existing_keys for key in activity_artifact_keys(source)):
        result["coach_status"] = "missing_artifacts"
        return
    moving = activity_metric(source.get("movingDuration"))
    if moving is None:
        moving = activity_metric(summary.get("movingDuration"))
    metadata = _coach_metadata(source, {"Moving Time": moving}, store)
    if metadata is None:
        result["coach_status"] = "activity_date_unknown"
        return
    plan = run_one(activity=metadata, store=store)
    activity_id = str(source["activityId"])
    blocked = plan.get("blocked_activities", [])
    result["coach_status"] = (
        "ready" if activity_id in plan.get("processed_sources", {})
        else str(blocked[0]["reason"]) if blocked else "pending"
    )
    result["coach_reused"] = activity_id in plan.get("reused_sources", {})


def _refresh_activities(activities, *, garmin, store, existing_keys, output, force, request_pause):
    results = []
    for index, activity in enumerate(activities):
        try:
            result = refresh_activity(
                activity,
                garmin=garmin,
                store=store,
                existing_keys=existing_keys,
                output=output,
                force=force,
            )
            if request_pause and index + 1 < len(activities):
                time.sleep(request_pause)
        except R2BudgetError:
            raise
        except Exception as exc:
            from .failure_diagnostics import log_failure

            log_failure(exc, stage="activity_refresh")
            if is_job_stopping_error(exc):
                raise RuntimeError(
                    "Garmin service or authentication error; stopping activity "
                    "change detection"
                ) from exc
            results.append({
                "id": str(activity.get("activityId") or ""),
                "status": "error",
                "error": str(exc),
            })
        else:
            # Target the imported prefix, including unfinished/reusable Coach
            # work on unchanged artifacts. A summary CSV may not contain it yet.
            # Failures here retain the CLI's nonzero exit instead of becoming
            # an apparently successful artifact-only refresh.
            _refresh_running_coach(activity, result, store=store, existing_keys=existing_keys)
            results.append(result)
    return results


def run(
    *,
    lookback_days: int = 30,
    max_activities: int = 50,
    activity_id: str | None = None,
    force: bool = False,
    request_pause: float = 0.15,
    output_dir: str = ".granular/activity-refresh",
    store: R2Store | None = None,
    garmin=None,
) -> dict[str, Any]:
    if not 1 <= lookback_days <= MAX_LOOKBACK_DAYS:
        raise ValueError(f"lookback_days must be between 1 and {MAX_LOOKBACK_DAYS}")
    if not 1 <= max_activities <= MAX_ACTIVITIES_PER_RUN:
        raise ValueError(
            f"max_activities must be between 1 and {MAX_ACTIVITIES_PER_RUN}"
        )
    if force and not activity_id:
        raise ValueError("force requires an explicit activity_id")

    from .sources.provider_capabilities import unsupported_result

    unsupported = unsupported_result(garmin, "activity_detail")
    if unsupported is not None:
        log_report("activity_refresh", unsupported)
        return unsupported

    store = store or R2Store()
    garmin = garmin or _login()
    existing_keys = store.list_keys("activities/")
    output = Path(output_dir)

    if activity_id:
        activity = garmin.get_activity(activity_id)
        if not isinstance(activity, dict):
            raise ValueError(f"Garmin activity was not found: {activity_id}")
        if str(activity.get("activityId") or "") != str(activity_id):
            raise ValueError("Garmin activity details do not match the requested ID")
        activities = [activity]
    else:
        end = date.today()
        start = end - timedelta(days=lookback_days - 1)
        activities = garmin.get_activities_by_date(
            start.isoformat(), end.isoformat(), sortorder="desc"
        )
        activities = [
            activity for activity in activities if is_supported_activity(activity)
        ][:max_activities]

    summaries = {}
    if not activity_id:
        for index, raw in enumerate(activities):
            if raw.get("activityId"):
                row = activity_from_summary(raw)
                if row.start is not None:
                    summaries[index] = row
    with ExitStack() as stack:
        if summaries:
            data = stack.enter_context(TemporaryDirectory(prefix="activity-summary-"))
            flow_id = uuid4().hex
            base = summary_publication.restore_with_base(data, store, flow_id=flow_id).base
        results = _refresh_activities(activities, garmin=garmin, store=store, existing_keys=existing_keys,
                                     output=output, force=force, request_pause=request_pause)
        if summaries:
            # Include unchanged artifacts so an interrupted summary commit can
            # be completed on a subsequent run without another FIT/TCX export.
            completed = [row for index, row in summaries.items()
                         if results[index]["status"] in {"refreshed", "baseline", "unchanged"}]
            if completed:
                write_dataset(completed, data, preserve_existing=True)
                summary_publication.publish_derived(
                    data, store=store, base=base, flow_id=flow_id, preserve_unchanged_generation=True,
                )

    counts: dict[str, int] = {}
    for result in results:
        status = str(result.get("status") or "unknown")
        counts[status] = counts.get(status, 0) + 1
    report = {
        "schema_version": 1,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "lookback_days": lookback_days,
        "forced_activity_id": activity_id if force else None,
        "activities_checked": len(results),
        "by_status": counts,
        "activities": results,
    }
    log_report("activity_refresh", report)
    return report


@safe_cli
def main():
    parser = SafeArgumentParser(
        description="Refresh changed recent Garmin activity artifacts."
    )
    parser.add_argument("--lookback-days", type=int, default=30)
    parser.add_argument("--max-activities", type=int, default=50)
    parser.add_argument("--activity-id")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    try:
        values = dict(
            lookback_days=args.lookback_days,
            max_activities=args.max_activities,
            activity_id=args.activity_id,
            force=args.force,
        )
        return run(**values)
    except ValueError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
