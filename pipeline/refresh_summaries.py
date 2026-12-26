"""Bounded summary refresh with separately checkpointed daily reconciliation."""
from __future__ import annotations

import json
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from botocore.exceptions import ClientError

from .granular import json_bytes
from .health_writer import write_health_dataset
from .night_baseline_refresh import summary_component_budget
from .output_privacy import SafeArgumentParser, log_report, safe_cli
from .r2_store import R2Store, missing_object
from .signal_series import DailySignalCollector
from .sources import garmin, garmin_health
from .summary_export import publish_derived as export_summaries
from .summary_publication import VerifiedEmptyDerivedBaseProof, prepare_normal_base
from .summary_restore import decode_summary
from .writer import write_dataset

POLICY = {"activities": {"recent": 7, "wide": 30}, "health": {"recent": 3, "wide": 14}}
PREFIX = "refresh/checks/v1/summary"
RECONCILE_INTERVAL = timedelta(hours=24)


def checkpoint_key(stream: str, wide: bool = True) -> str:
    return f"{PREFIX}/{stream}/{'reconciliation' if wide else 'recent'}.json"


def _read_check(store, stream):
    try:
        raw = store.get(checkpoint_key(stream))
    except KeyError:
        return None
    except ClientError as exc:
        if not missing_object(exc):
            raise
        return None
    try:
        return json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return None


def _recent_allowed(check, stream, now):
    if not isinstance(check, dict):
        return False
    try:
        checked = datetime.fromisoformat(check["checked_at"])
        start = datetime.fromisoformat(check["start_date"]).date()
        end = datetime.fromisoformat(check["end_date"]).date()
        expected_span = POLICY[stream]["wide"] - (stream == "health")
        return (check.get("schema_version") == 1 and check.get("kind") == "summary-source-check"
                and check.get("stream") == stream and check.get("status") == "checked"
                and check.get("scope") == "reconciliation"
                and checked.tzinfo is not None and timedelta(0) <= now - checked < RECONCILE_INTERVAL
                and (end - start).days == expected_span
                and end <= now.date() and end >= now.date() - timedelta(days=1)
                and isinstance(check.get("summary_sha256"), str) and len(check["summary_sha256"]) == 64)
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def select_windows(store, data_dir, now, *, force_reconcile=False, required_wide_scopes=(),
                   prefer_recent=False):
    """Use wide windows for initial datasets, forced repair and ordinary due reconciliation."""
    windows = {}
    for stream, filename, header in [("activities", "activities.csv", "Activity ID,"),
                                     ("health", "health_daily.csv", "Date,")]:
        path = Path(data_dir) / filename
        exists = path.is_file()
        if exists:
            decode_summary(path.read_bytes(), header)
        check = _read_check(store, stream) if not prefer_recent else None
        wide = (force_reconcile or stream in required_wide_scopes or not exists
                or not (prefer_recent or _recent_allowed(check, stream, now)))
        days = POLICY[stream]["wide" if wide else "recent"]
        # Keep the existing activity adapter's inclusive `days_back` semantics.
        start = now.date() - timedelta(days=days - (stream == "health"))
        windows[stream] = {"mode": "reconciliation" if wide else "recent",
                           "start": start, "end": now.date(), "days_argument": days}
    return windows


def _valid_activity(activity):
    return (activity.start is not None and isinstance(activity.source_id, str)
            and activity.source_id.isascii() and activity.source_id.isdigit()
            and int(activity.source_id) > 0)


@contextmanager
def provider_diagnostics(client):
    """Measure selected source boundaries without URLs, arguments or bodies."""
    from .sources.provider_capabilities import capabilities_for
    stats={"garmin_api_calls":0,"garmin_api_errors":0}
    began=time.perf_counter()
    if capabilities_for(client)["provider"]=="personal":
        before=dict(client.metrics)
        try:
            yield stats
        except Exception:
            stats["garmin_api_errors"]+=1
            raise
        finally:
            stats["garmin_api_calls"]=client.metrics["fitness_http_attempts"]-before["fitness_http_attempts"]
            for key in ("auth_http_attempts","identity_http_attempts","body_bytes"):
                stats[key]=client.metrics[key]-before[key]
            stats["measurement_basis"]="personal_http_attempts"
            stats["elapsed_ms"]=round((time.perf_counter()-began)*1000)
        return
    # Legacy counter semantics remain SDK connectapi calls, excluding login.
    original=client.connectapi
    def counted(*args,**kwargs):
        stats["garmin_api_calls"]+=1
        try:
            return original(*args,**kwargs)
        except Exception:
            stats["garmin_api_errors"]+=1
            raise
    client.connectapi=counted
    try:
        yield stats
    finally:
        client.connectapi=original
        stats["elapsed_ms"]=round((time.perf_counter()-began)*1000)


def run(data_dir="data", *, store=None, client=None, now=None, force_reconcile=False,
        request_pause=0.15, base=None, flow_id=None, night_source_checks=False,
        source_only_night=False, battery_plan=None, battery_login=None):
    started = time.perf_counter()
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("Summary refresh clock must include a timezone")
    now = now.astimezone(timezone.utc)
    store = store or R2Store()
    missing = {stream for stream, filename in [("activities", "activities.csv"), ("health", "health_daily.csv")]
               if not (Path(data_dir) / filename).is_file()}
    flow_id = flow_id or uuid4().hex
    base = prepare_normal_base(data_dir, store=store, flow_id=flow_id, base=base, allow_direct_initial=True)
    if source_only_night and isinstance(base, VerifiedEmptyDerivedBaseProof):
        missing = POLICY.keys()
    windows = select_windows(store, data_dir, now, force_reconcile=force_reconcile,
                             required_wide_scopes=missing, prefer_recent=source_only_night)
    client = client or garmin._login()
    health_stats = {"sdk_calls": 0, "source_errors": 0, "invalid_dates": 0}
    signals = DailySignalCollector(store)
    activity_window, health_window = windows["activities"], windows["health"]
    battery = None
    options = {}
    if battery_plan is not None:
        from .night_battery import NightBattery

        if not source_only_night or not night_source_checks:
            raise ValueError("Night battery requires a scheduled source check.")
        battery = NightBattery(battery_plan, signals, health_window, client, battery_login)
        options["battery_reply"] = battery.connect_reply
    with provider_diagnostics(client) as calls:
        activities = garmin.fetch(days_back=activity_window["days_argument"], data_dir=data_dir,
                                  client=client, end_date=activity_window["end"])
        health = garmin_health.fetch(health_window["start"], health_window["end"], client=client,
                                    request_pause=request_pause, diagnostics=health_stats, signal_sink=signals.collect,
                                    collect_stress=True, **options)
    # An activity without a UTC start cannot be serialized. Preserve prior data
    # and leave that scope due rather than recording a successful reconciliation.
    activity_complete = all(_valid_activity(activity) for activity in activities)
    covered_days = {row["Date"] for row in health}
    expected_days = (health_window["end"] - health_window["start"]).days + 1
    health_complete = (health_stats["source_errors"] == health_stats["invalid_dates"] == 0
                       and len(covered_days) == expected_days)
    write_dataset([activity for activity in activities if _valid_activity(activity)],
                  data_dir, preserve_existing=True)
    write_health_dataset(health, data_dir, preserve_existing=True)
    # Receipts are published only after both summaries, snapshots and manifest
    # have been successfully exported. Partial metrics retain old CSV values.
    manifest = export_summaries(data_dir, store=store, base=base, flow_id=flow_id)
    with summary_component_budget(store):
        signal_report = signals.publish(source_checks=night_source_checks,
                                        refresh_references=not source_only_night)
        if battery:
            curve = battery.finish(signal_report)
    hashes = {entry["name"]: entry["sha256"] for entry in manifest["files"]}
    ready = {"activities": activity_complete, "health": health_complete}
    checkpoints = 0
    for stream, filename in [("activities", "activities.csv"), ("health", "health_daily.csv")]:
        if not ready[stream]:
            continue
        window = windows[stream]
        receipt = {"schema_version": 1, "kind": "summary-source-check", "stream": stream,
                   "status": "checked", "scope": window["mode"],
                   "checked_at": now.isoformat(), "start_date": window["start"].isoformat(),
                   "end_date": window["end"].isoformat(), "summary_sha256": hashes[filename]}
        if window["mode"] == "reconciliation":
            store.put(checkpoint_key(stream), json_bytes(receipt), "application/json")
            checkpoints += 1
        store.put(checkpoint_key(stream, wide=False), json_bytes(receipt), "application/json")
        checkpoints += 1
    report = {"schema_version": 1, "kind": "summary-window-refresh",
              "status": "complete" if all(ready.values()) else "partial",
              "windows": {stream: {"mode": window["mode"],
                                    "calendar_days": (window["end"] - window["start"]).days + 1,
                                    "source_checked": ready[stream]}
                          for stream, window in windows.items()},
              "activity_rows_fetched": len(activities), "health_rows_fetched": len(health),
              "health_diagnostics": health_stats, "provider_diagnostics": calls,
              "signals": signal_report,
              "checkpoints_written": checkpoints,
              "elapsed_ms": round((time.perf_counter() - started) * 1000)}
    if battery:
        report["battery_curve"] = curve
        if curve["partial"]:
            report["status"] = "partial"
    log_report("refresh_summaries", report)
    return report


@safe_cli
def main():
    parser = SafeArgumentParser(description="Refresh recent summaries and reconcile daily.")
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--force-reconcile", action="store_true")
    args = parser.parse_args()
    run(args.data_dir, force_reconcile=args.force_reconcile)


if __name__ == "__main__":
    main()
