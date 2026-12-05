"""Fetch recent night sources and refresh references, preserving local clocks."""

from __future__ import annotations

import json
import os
import re
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from botocore.exceptions import ClientError

from .activity_backfill import is_job_stopping_error
from .freshness import publish, receipt, recent_day
from .health_sync import HealthNotReady, finalize_days, normalize_day, store_day
from .output_privacy import SafeArgumentParser, safe_cli
from .r2_store import R2BudgetError, R2Store, missing_object
from .sources.garmin import _login


def _checked_heart_rate(store, day, wake_date, instant, calendar, *, snapshot_cache=None):
    from .granular import sha256
    from .signal_series import MAX_STORED_BYTES, signal_key

    try:
        proof = json.loads(store.get_bounded(
            f"refresh/checks/v1/health/signals/{day}.json", 65536))
    except ClientError as exc:
        if not missing_object(exc):
            raise
        return None
    if (not isinstance(proof, dict) or proof.get("schema_version") != 1
            or proof.get("kind") != "health-source-check" or proof.get("status") != "ready"
            or proof.get("stream") != "signals" or proof.get("date") != day
            or proof.get("scope") != f"health/signals/{day}"
            or proof.get("source_key") != signal_key(day)
            or not isinstance(proof.get("source_sha256"), str)
            or re.fullmatch("[a-f0-9]{64}", proof["source_sha256"]) is None):
        raise ValueError("Stored HR source check is invalid")
    checked = datetime.fromisoformat(proof["checked_at"].replace("Z", "+00:00"))
    if checked.tzinfo is None or checked.utcoffset() is None or checked > instant:
        raise ValueError("Stored HR source-check time is invalid")
    if checked.astimezone(calendar).date().isoformat() < wake_date:
        return None
    try:
        snapshot = store.get_snapshot(signal_key(day), max_bytes=MAX_STORED_BYTES)
    except ClientError as exc:
        if not missing_object(exc):
            raise
        return None
    if sha256(snapshot.data) != proof["source_sha256"]:
        return None
    if snapshot_cache is not None:
        snapshot_cache[signal_key(day)] = snapshot
    return proof


def _night_heart_rate_checks(store, plans, instant, calendar):
    """Preflight dated checks before provider access; judge their combined night."""
    from .native_night import NativeNightReader, add_readings, empty_channel, finish, require
    from .signal_series import DailySignalCollector, signal_key

    snapshots = {}
    days = sorted({day for plan in plans.values() for day in plan[3]})
    by_date = {
        day: _checked_heart_rate(
            store, day, max(wake for wake, plan in plans.items() if day in plan[3]),
            instant, calendar, snapshot_cache=snapshots)
        for day in days
    }
    previous = DailySignalCollector(store)
    for day in days:
        if signal_key(day) not in snapshots:
            previous._previous(day)
    checks = {wake: {day: by_date[day] for day in plan[3]} for wake, plan in plans.items()}
    reader = NativeNightReader(store, timezone=calendar.key, snapshot_cache=snapshots)
    for wake, by_day in checks.items():
        start, end = plans[wake][1:3]
        channel = empty_channel("bpm")
        for day, proof in by_day.items():
            if (proof is None or start is None or end is None
                    or datetime.fromisoformat(proof["checked_at"].replace("Z", "+00:00")) < end):
                by_day[day] = None
                continue
            raw = reader.source("signals", day)[0].get("channels", {}).get("heart_rate")
            if raw is None:
                by_day[day] = None
                continue
            require(isinstance(raw, dict) and raw.get("status") in {"available", "no_data"}
                    and raw.get("unit") == "bpm")
            add_readings(channel, raw.get("readings"), False, start, end)
        if start is not None and end is not None:
            finish(channel, start, end, True)
        # Judge the whole window without requiring each neighboring day to
        # contain a point. A missing/early daily check still needs its own fetch.
        if not channel["points"]:
            checks[wake] = {day: None for day in by_day}
    return checks


def _sleep_pulse_channel(day, raw, accepted_sleep, occupied):
    from .granular import json_bytes, sha256
    from .native_night import instant
    from .signal_series import MAX_POINTS

    if not isinstance(raw, dict):
        return None
    dto = raw.get("dailySleepDTO")
    if not isinstance(dto, dict) or dto.get("calendarDate") != day:
        return None
    try:
        supplied = normalize_day("sleep", day, raw)
    except HealthNotReady:
        return None
    clocks = ("sleep_start_gmt", "sleep_end_gmt")
    first, last = (instant(accepted_sleep.get(key)) for key in clocks)
    if not first or not last or (first, last) != tuple(instant(supplied.get(key)) for key in clocks):
        return None
    rows = raw.get("sleepHeartRate")
    if not isinstance(rows, list) or not 0 < len(rows) <= MAX_POINTS:
        return None
    samples = {}
    for row in rows:
        if not isinstance(row, dict) or row.keys() != {"startGMT", "value"}:
            return None
        stamp, bpm = row["startGMT"], row["value"]
        if type(stamp) is not int or (bpm is not None and (type(bpm) is not int or bpm < 0)):
            return None
        clock = instant(stamp, "epoch_milliseconds")
        if clock is None:
            return None
        if not first <= clock < last or bpm in (None, 0):
            continue
        if stamp in samples and samples[stamp] != bpm:
            return None
        samples[stamp] = bpm
    readings = [
        {"timestamp": stamp, "value": bpm, "time_basis": "utc",
         "timestamp_unit": "epoch_milliseconds", "timestamp_field": "sleepHeartRate[].startGMT"}
        for stamp, bpm in sorted(samples.items()) if stamp not in occupied
    ]
    if not readings:
        return None
    return {"status": "available", "unit": "bpm", "readings": readings,
            "quality_flags": ["partial_source", "source_completeness_unknown"],
            "source_method": "get_sleep_data", "source_field": "sleepHeartRate", "sleep_wake_date": day,
            "source_sha256": sha256(json_bytes({"wake_date": day, "start": first.isoformat(),
                                               "end": last.isoformat(), "samples": sorted(samples.items())}))}


def use_sleep_pulse(store, garmin, wake_dates, daily, *, timezone=None, sleep_sources=None):
    """Add missing recorded wake-window pulse only after a verified daily placeholder."""
    pending = set(daily.get("pending_heart_rate_dates", []))
    if not pending:
        return daily
    from .native_night import NativeNightReader
    from .signal_series import DailySignalCollector, available_heart_instants, signal_key

    failed = {row["date"] for row in daily["source_results"]
              if row["status"] in {"invalid_response", "import_error"}}
    reader = NativeNightReader(store, timezone=timezone)
    collector = DailySignalCollector(store)
    staged = set()
    wakes = []
    for wake in wake_dates:
        dates = reader.heart_rate_source_dates(wake)
        if not pending.intersection(dates) or failed.intersection(dates):
            continue
        if sleep_sources is None and len(wake_dates) == 1:
            raw = garmin.get_sleep_data(wake)
        else:
            raw = (sleep_sources or {}).get(wake)
        if raw is None:
            continue
        final = reader.source("sleep", wake)
        if final is None:
            continue
        occupied = set(staged)
        for day in dates:
            before = reader.source("signals", day)
            if before:
                occupied.update(available_heart_instants(before[0].get("channels", {}).get("heart_rate")))
        # A new .json would shadow an existing legacy .json.gz in both readers.
        if reader.proof.get(signal_key(wake) + ".gz", {}).get("status") == "present":
            continue
        channel = _sleep_pulse_channel(wake, raw, final[0], occupied)
        if channel:
            collector.collect_sleep_pulse(wake, channel)
            staged.update(point["timestamp"] for point in channel["readings"])
            wakes.append(wake)
    if wakes:
        collector.publish(refresh_references=False)
        daily["sleep_pulse_wake_dates"] = wakes
    return daily


def collect_heart_rate(store, garmin, wake_dates, *, timezone=None, reuse_checks=False,
                       now=None, login=None, sleep_sources=None) -> dict:
    """Use the native reader's exact source calendars, including travel clocks."""
    from .native_night import NativeNightReader
    from .signal_series import DailySignalCollector

    reader = NativeNightReader(store, timezone=timezone)
    plans = {wake: reader._night_source_plan(wake) for wake in wake_dates}
    source_days = {wake: plan[3] for wake, plan in plans.items()}
    days = sorted({day for selected in source_days.values() for day in selected})
    if len(days) > 7:
        raise ValueError("Recent night HR source calendar exceeds the bounded overlap")
    collector = DailySignalCollector(store)
    uncollected = []
    reused = []
    instant = now or datetime.now(UTC)
    calendar = ZoneInfo(timezone or "UTC")
    checks = _night_heart_rate_checks(store, plans, instant, calendar) if reuse_checks else {}
    for day in days:
        if reuse_checks:
            proofs = [checks[wake][day] for wake, selected in source_days.items() if day in selected]
            if proofs and all(proof is not None for proof in proofs):
                reused.append(proofs[-1])
                continue
        try:
            garmin = garmin or (login or _login)()
            raw = garmin.get_heart_rates(day)
        except Exception as exc:
            if is_job_stopping_error(exc):
                raise RuntimeError("Garmin service or authentication error") from exc
            uncollected.append({"date": day, "status": "import_error"})
            continue
        collector.collect(day, "heart_rate", raw)
    result = collector.publish(source_checks=True, refresh_references=False)
    result["source_records"].extend(reused)
    result["source_results"].extend({"date": row["date"], "status": "stored"} for row in reused)
    result["source_results"].extend(uncollected)
    result["status"] = ("stored" if days and all(
        row["status"] == "stored" for row in result["source_results"])
        else "import_error" if any(row["status"] in {"invalid_response", "import_error"}
                                  for row in result["source_results"])
        else "garmin_not_ready")
    result = use_sleep_pulse(store, garmin, wake_dates, result, timezone=timezone, sleep_sources=sleep_sources)
    if reuse_checks and result["status"] == "stored" and len(reused) != len(days):
        current = NativeNightReader(store, timezone=timezone)
        if any(not current.night(wake)["channels"]["heart_rate"]["points"] for wake in wake_dates):
            # A valid daily curve can still have no points in the finished night.
            # Keep its data/receipt, without widening the daily-placeholder fallback.
            result["status"] = "garmin_not_ready"
    return result


def refresh_references(store, wake_dates, *, rolling_windows=None, fresh_endpoint=None):
    """Finish selected rolling work and retain the existing bounded calendar tail."""
    from .night_baseline_refresh import refresh_pending, refresh_recent_night_references

    if fresh_endpoint is not None:
        from .fresh_night_references import refresh_current_night

        fresh = refresh_current_night(store, fresh_endpoint)
        if fresh["status"] != "not_run_not_current":
            return fresh
    cache = {}
    report = refresh_recent_night_references(store, wake_dates=wake_dates, snapshot_cache=cache,
                                            rolling_windows=rolling_windows)
    tail = refresh_pending(store, snapshot_cache=cache, rolling_windows=rolling_windows)
    report["calendar_refresh"] = tail
    for name in ("products_written", "products_unchanged", "periods_completed"):
        report[name] = report.get(name, 0) + tail.get(name, 0)
    for name in ("pending", "deferred_open", "closed_pending", "component_operations"):
        if name in tail:
            report[name] = tail[name]
    report["closed_remaining"] = tail.get("closed_pending")
    held = (report.get("held_periods", 0), tail.get("held_periods", 0))
    report["held_periods"] = None if None in held else max(held)
    report["blocked"] = sorted(set(report.get("blocked", []) + tail.get("blocked", [])))
    if tail.get("status") in {"held", "calendar_timezone_required"}:
        report["status"] = tail["status"]
    elif report.get("selected_remaining") == 0 and tail.get("closed_pending"):
        report["status"] = "bounded_pending"
    return report


def run(*, run_id: str, wake_date: str, request_id: str | None = None,
        store=None, garmin=None) -> dict:
    recent_day(wake_date)
    store = store or R2Store()
    scope = f"night/{wake_date}"
    receipt(store, run_id, request_id, scope)
    garmin = garmin or _login()
    report = {"schema_version": 1, "kind": "latest-night", "wake_date": wake_date,
              "status": "pending", "sleep_status": "not_checked", "hrv_status": "not_checked"}
    source_checked = True
    sleep_sources = {}
    from .sources.provider_capabilities import capabilities_for
    supported = capabilities_for(garmin)
    for stream in ("sleep", "hrv"):
        if stream == "sleep" and not supported["sleep_stages"]:
            report["sleep_status"] = "unsupported"
            report["unsupported_features"] = ["sleep_stages"]
            source_checked = False
            continue
        try:
            raw = (garmin.get_sleep_data(wake_date) if stream == "sleep"
                   else garmin.get_hrv_data(wake_date))
            try:
                record = store_day(store, stream, wake_date, raw)
            except HealthNotReady as exc:
                report[f"{stream}_status"] = exc.status
                if exc.status != "garmin_not_ready":
                    source_checked = False
                continue
            if stream == "sleep":
                sleep_sources[wake_date] = raw
            finalize_days(store, stream, [record])
            report[f"{stream}_status"] = "stored"
            report[f"{stream}_reused"] = not record["written"]
        except R2BudgetError:
            raise
        except Exception as exc:
            if is_job_stopping_error(exc):
                raise RuntimeError("Garmin service or authentication error") from exc
            # Partial/failed calls do not advance a successful scope checkpoint.
            source_checked = False
            report[f"{stream}_status"] = "import_error"
    report["status"] = "stored" if all(report[f"{s}_status"] == "stored"
                                          for s in ("sleep", "hrv")) else "pending"
    report["heart_rate"] = (collect_heart_rate(
        store, garmin, [wake_date], timezone=os.environ.get("HEALTH_TIMEZONE"), sleep_sources=sleep_sources)
        if report["sleep_status"] == "stored" else {
            "status": "garmin_not_ready" if report["sleep_status"] == "garmin_not_ready" else "not_checked",
            "source_results": [], "source_records": []})
    report["heart_rate_status"] = report["heart_rate"]["status"]
    if report["heart_rate_status"] == "import_error":
        source_checked = False
        report["status"] = "partial"
    elif report["heart_rate_status"] != "stored":
        report["status"] = "pending"
    if not source_checked:
        report["baseline_refresh"] = {"status": "not_run_source_failure"}
    elif report["sleep_status"] == "stored":
        report["baseline_refresh"] = refresh_references(
            store, [wake_date], fresh_endpoint=(wake_date if all(report[f"{stream}_status"] == "stored"
            for stream in ("sleep", "hrv", "heart_rate")) else None))
    else:
        from .night_baseline_refresh import refresh_pending
        report["baseline_refresh"] = refresh_pending(store)
    return publish(store, run_id, scope, report, source_checked=source_checked)


@safe_cli
def main() -> None:
    parser = SafeArgumentParser(description="Import one recent Garmin night")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--wake-date", required=True)
    parser.add_argument("--request-id")
    args = parser.parse_args()
    run(run_id=args.run_id, wake_date=args.wake_date, request_id=args.request_id)


if __name__ == "__main__":
    main()
