"""Reconcile a bounded recent overlap without touching historical backfill plans."""

from __future__ import annotations

from datetime import date, timedelta

from .activity_backfill import is_job_stopping_error
from .health_sync import (
    NIGHT_STREAMS,
    HealthNotReady,
    finalize_days,
    publish_completed_nights,
    store_day,
)
from .output_privacy import SafeArgumentParser, log_report, safe_cli
from .r2_store import R2Store
from .sources.garmin import _login

MAX_DAYS = 14


def run(
    *, days: int = 3, streams=NIGHT_STREAMS, store=None, garmin=None, today: date | None = None,
    night_references=False, heart_rate=None, defer_fresh_references=False, source_only_night=False,
    allow_admission_drain=True, source_plan=None,
) -> dict:
    selected = tuple(dict.fromkeys(streams))
    if (not isinstance(days, int) or isinstance(days, bool) or not 1 <= days <= MAX_DAYS
            or not selected or any(stream not in NIGHT_STREAMS for stream in selected)):
        raise ValueError("Choose sleep/HRV and a 1-14 day overlap")
    store = store or R2Store()
    if source_plan is not None:
        from .morning_source_plan import MorningSources

        if (not isinstance(source_plan, MorningSources) or days != 1
                or garmin is not None and garmin is not source_plan):
            raise ValueError("Source plans require one explicit morning connection group")
        garmin = source_plan
    else:
        garmin = garmin or _login()
    from .sources.provider_capabilities import capabilities_for

    supported = ({"sleep_stages": source_plan.supported("sleep_stages")}
                 if source_plan is not None else capabilities_for(garmin))
    end = today or date.today()
    from .night_baseline_refresh import RecordedSourceHold, source_capacity

    results = {}
    all_records = {}
    validation_rejections = []
    sleep_sources = {}
    for stream in selected:
        if stream == "sleep" and not supported["sleep_stages"]:
            results[stream] = {"status": "unsupported", "days_checked": 0, "days_ready": 0,
                               "days_not_ready": 0, "source_errors": 0, "objects_written": 0,
                               "objects_unchanged": 0, "checkpoints_written": 0,
                               "months_written": 0, "months_unchanged": 0}
            all_records[stream] = []
            continue
        records = []
        failures = 0
        not_ready = 0
        admitted_days = source_capacity(
            store, days, checkpoint_puts=4 + 3 * days,
            drain_references=allow_admission_drain and not source_only_night,
        )
        for offset in range(admitted_days):
            day = (end - timedelta(days=offset)).isoformat()
            try:
                raw = (garmin.get_sleep_data(day) if stream == "sleep"
                       else garmin.get_hrv_data(day))
            except Exception as exc:
                from .failure_diagnostics import log_failure

                log_failure(exc, stage="recent_health")
                if is_job_stopping_error(exc):
                    raise RuntimeError("Garmin service or authentication error") from exc
                failures += 1
                continue
            try:
                records.append(store_day(store, stream, day, raw))
                if stream == "sleep" and night_references:
                    sleep_sources[day] = raw
            except RecordedSourceHold:
                not_ready += 1
            except HealthNotReady as exc:
                not_ready += 1
                if exc.status in ("invalid_response", "wrong_date", "garmin_not_ready"):
                    validation_rejections.append({"stream": stream, "date": day, "category": exc.status})
                if exc.status != "garmin_not_ready":
                    failures += 1
        # Storage/auth/budget/index failures propagate; failed scopes keep their
        # previous successful check. Other successfully checked dates may advance.
        index = finalize_days(store, stream, records)
        all_records[stream] = records
        results[stream] = {
            "days_checked": admitted_days, "days_requested": days,
            "days_deferred": days - admitted_days, "days_ready": len(records), "days_not_ready": not_ready,
            "source_errors": failures, "objects_written": sum(item["written"] for item in records),
            "objects_unchanged": sum(not item["written"] for item in records),
            "checkpoints_written": len(records), "months_written": len(index["months_written"]),
            "months_unchanged": len(index["months_unchanged"]),
        }
    report = {"schema_version": 1, "kind": "recent-health-sync",
              "status": "complete" if all(item["days_ready"] == days for item in results.values()) else "partial",
              "night_checkpoints_written": publish_completed_nights(store, all_records),
              "streams": results, "health_validation_rejections": validation_rejections}
    from .night_baseline_refresh import refresh_pending

    supported_results = [value for value in results.values() if value.get("status") != "unsupported"]
    if not supported_results:
        report["baseline_refresh"] = {"status": "not_run_unsupported"}
    elif all(value["source_errors"] > 0 and value["days_ready"] == 0 for value in supported_results):
        # Admission already checked bounded queue capacity before source calls.
        # A wholly failed source phase does not start unrelated tail publication.
        report["baseline_refresh"] = {"status": "not_run_source_failure"}
    else:
        deferred = {"status": "not_run", "reason": "separate_morning"} if source_only_night else None
        if night_references:
            import os

            from .latest_night import collect_heart_rate, refresh_references, use_sleep_pulse

            wake_dates = sorted({row["date"] for records in all_records.values() for row in records})
            timezone = os.environ.get("HEALTH_TIMEZONE")
            if source_plan is not None and not source_plan.same_provider("sleep_stages", "heart_rate_readings"):
                # Do not silently supplement the selected pulse provider from
                # a different connection's sleep response.
                sleep_sources = {}
            report["heart_rate"] = (
                use_sleep_pulse(store, garmin, wake_dates, heart_rate, timezone=timezone, sleep_sources=sleep_sources)
                if heart_rate is not None else collect_heart_rate(
                    store, garmin, wake_dates, timezone=timezone, reuse_checks=True, sleep_sources=sleep_sources))
            hr_results = report["heart_rate"].get("source_results", [])
            if report["heart_rate"].get("status") == "garmin_not_ready" or any(
                    row["status"] != "stored" for row in hr_results):
                report["status"] = "partial"
            report["baseline_refresh"] = (
                {"status": "not_run_source_failure"} if any(
                    row["status"] in {"invalid_response", "import_error"} for row in hr_results)
                else deferred if deferred is not None
                else {"status": "bounded_pending", "selected_remaining": 10} if defer_fresh_references
                else refresh_references(store, wake_dates, fresh_endpoint=end.isoformat())
                if wake_dates else refresh_pending(store))
        else:
            report["baseline_refresh"] = deferred if deferred is not None else refresh_pending(store)
    log_report("recent_health", report)
    if source_plan is not None:
        report["source_plan"] = source_plan.report()
    return report


@safe_cli
def main() -> None:
    parser = SafeArgumentParser(description="Reconcile recent sleep and HRV incrementally")
    parser.add_argument("--days", type=int, default=3)
    parser.add_argument("--stream", action="append", choices=NIGHT_STREAMS)
    args = parser.parse_args()
    try:
        run(days=args.days, streams=args.stream or NIGHT_STREAMS)
    except ValueError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
