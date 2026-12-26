"""One bounded refresh orchestration for chat dispatch, schedules and local use."""

from __future__ import annotations

import json
import os
import re
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from . import (
    fetch,
    health_index_reconcile,
    latest_activity,
    latest_night,
    manual_activity_refresh,
    night_followup,
    recent_body,
    recent_health,
    refresh_summaries,
    summary_export,
    summary_restore,
    training_sync,
)
from .actions_receipt_schema import MORNING_SCHEDULES
from .dispatch_receipt import publish_start, valid_request_id, workflow_receipt
from .freshness import recent_day, repair_day
from .granular import json_bytes
from .local_bootstrap import prepare_environment
from .output_privacy import SafeArgumentParser, log_report, safe_cli
from .r2_store import R2Store
from .sources.garmin import _login
from .summary_publication import SummaryUnverified, VerifiedEmptyDerivedBaseProof
from .training_day import configuration as training_configuration


@dataclass(frozen=True)
class RefreshRequest:
    mode: str = "general"
    scheduled: bool = False
    include_granular: bool = False
    run_id: str = "0"
    request_id: str | None = None
    wake_date: str | None = None
    activity_id: str | None = None
    expected_date: str | None = None
    new_activity_expected: bool = True
    repair_only: bool = False
    health_start: str | None = None
    health_end: str | None = None
    backfill_start_year: str | None = None
    backfill_end_year: str | None = None

    def validate(self):
        if any(type(getattr(self, name)) is not bool for name in
               ("scheduled", "include_granular", "new_activity_expected", "repair_only")):
            raise ValueError("Refresh flags must be booleans")
        if self.mode not in {"general", "activity", "night"}:
            raise ValueError("Choose general, activity or night refresh")
        if not re.fullmatch(r"\d+", self.run_id):
            raise ValueError("run_id must contain digits only")
        if self.request_id is not None and not valid_request_id(self.request_id):
            raise ValueError("Invalid request_id")
        if self.scheduled and (self.mode != "general" or self.include_granular or self.backfill):
            raise ValueError("Scheduled refresh must use the normal bounded general mode")
        if self.repair_only and self.mode != "activity":
            raise ValueError("R2-only repair requires activity mode")
        if self.mode != "general" and self.backfill:
            raise ValueError("Targeted refresh cannot include historical backfill")
        if self.mode == "night" and not self.wake_date:
            raise ValueError("Night mode requires wake_date")
        for value in (self.wake_date, self.expected_date, self.health_start, self.health_end):
            if value and (not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value)
                          or date.fromisoformat(value).isoformat() != value):
                raise ValueError("Dates must use YYYY-MM-DD")
        if self.activity_id and not re.fullmatch(r"\d{1,20}", self.activity_id):
            raise ValueError("activity_id must be a numeric Garmin ID")
        if self.mode == "night":
            recent_day(self.wake_date)
        if self.mode == "activity" and self.expected_date:
            (repair_day if self.repair_only else recent_day)(self.expected_date)
        if bool(self.health_start) != bool(self.health_end):
            raise ValueError("Both health_start and health_end are required")
        if bool(self.backfill_start_year) != bool(self.backfill_end_year):
            raise ValueError("Both backfill years are required")
        if self.health_start and self.backfill_start_year:
            raise ValueError("Choose date inputs or year inputs, not both")
        if self.health_start and self.health_start > self.health_end:
            raise ValueError("health_start cannot be after health_end")
        if self.backfill_start_year:
            for year in (self.backfill_start_year, self.backfill_end_year):
                if not re.fullmatch(r"\d{4}", year) or not 1 <= int(year) <= 9999:
                    raise ValueError("Backfill years must contain four valid digits")
            if self.backfill_start_year > self.backfill_end_year:
                raise ValueError("backfill_start_year cannot be after backfill_end_year")

    @property
    def backfill(self):
        return any((self.health_start, self.health_end, self.backfill_start_year, self.backfill_end_year))


class MeasuredGarmin:
    """Lazy shared login; count connectapi attempts, without logging arguments."""
    def __init__(self, login, *, routed=False):
        if login is _login and not routed:
            from .sources.provider_config import selection
            chosen = selection(os.environ)
            self.login = lambda: login(chosen=chosen)
        else:
            self.login = login
        self.client = None
        self.calls = self.errors = 0
        self.available = False
        self.original = None
        self.elapsed_ms = 0.0
        self.login_ms = None

    def get(self, *, chosen=None):
        # MorningSources owns the per-provider cache. Personal has no legacy
        # connectapi hook and must never receive the cached legacy client.
        if chosen is not None or self.client is None:
            started = time.perf_counter()
            try:
                client = self.login() if chosen is None else self.login(chosen=chosen)
            finally:
                self.login_ms = (self.login_ms or 0) + (time.perf_counter() - started) * 1000
            if chosen is not None and chosen.provider == "personal":
                return client
            self.client = client
            original = getattr(self.client, "connectapi", None)
            self.available = callable(original)
            self.original = original
            if self.available:
                def counted(*args, **kwargs):
                    self.calls += 1
                    started = time.perf_counter()
                    try:
                        return original(*args, **kwargs)
                    except Exception:
                        self.errors += 1
                        raise
                    finally:
                        self.elapsed_ms += (time.perf_counter() - started) * 1000
                self.client.connectapi = counted
        return self.client


def _publish_diagnostics(report, *, store, run_id, original_failure):
    """One guarded PUT, with its own sanitized log-only measurement."""
    if run_id == "0":
        return
    started = time.perf_counter()
    before = dict(getattr(store, "operations", {}))
    publication = {"schema_version": 1, "kind": "refresh-diagnostics-publication", "status": "skipped"}
    try:
        if isinstance(original_failure, (KeyboardInterrupt, SystemExit)):
            publication["reason"] = "interrupted"
        elif store is None:
            publication["reason"] = "no_write_inventory"
            report["diagnostics_persistence_skipped"] = True
        else:
            store.put(f"refresh/diagnostics/v1/{run_id}.json", json_bytes(report), "application/json")
            publication["status"] = "stored"
    except Exception as error:
        from .failure_diagnostics import log_failure

        log_failure(error, stage="refresh-diagnostics-publication", operation="checkpoint")
        publication["status"] = "failed"
        report["diagnostics_persistence_failed"] = True
        if original_failure is None:
            raise
    finally:
        publication.update(elapsed_ms=round((time.perf_counter() - started) * 1000),
            r2_sdk_operations={key: value - before.get(key, 0)
                               for key, value in getattr(store, "operations", {}).items()})
        # Its own PUT cannot time itself in the stored object without another PUT.
        log_report("refresh-diagnostics-publication", publication)


def run(
    request: RefreshRequest,
    *,
    data_dir="data",
    store_factory=R2Store,
    login=_login,
    diagnostics_file: Path | None = None,
    workflow_context=None,
) -> dict:
    request.validate()  # Reject incompatible inputs before login or storage access.

    morning_slot = workflow_context is not None and any(
        workflow_context.get("ACTIONS_CRON_EXPRESSION") == slot["cron_expression"]
        for slot in MORNING_SCHEDULES
    )
    morning = request.scheduled and morning_slot
    source_only_night = (
        request.scheduled and workflow_context is not None
        and workflow_context.get("REFRESH_EVENT") == "schedule"
        and workflow_context.get("ACTIONS_CRON_EXPRESSION") == "15 3 * * *"
    )
    startup = workflow_receipt(request, workflow_context)
    startup_saved = startup is None
    data = Path(data_dir)
    baseline = data.parent / ".granular/on-demand-baseline.json"
    plan = None
    if workflow_context is not None and "GARMIN_MORNING_SOURCES" in workflow_context and not source_only_night:
        from .morning_source_plan import configured_morning_plan

        if (not morning or any((request.request_id, request.wake_date, request.activity_id, request.expected_date))
                or workflow_context.get("REFRESH_EVENT") != "schedule"
                or workflow_context.get("GITHUB_EVENT_NAME") != "schedule"
                or os.environ.get("GITHUB_EVENT_NAME") != "schedule"):
            raise ValueError("Morning source selection requires a scheduled refresh.")
        plan = configured_morning_plan(workflow_context)
    battery = None
    if workflow_context is not None and workflow_context.get("GARMIN_NIGHT_BATTERY_PROVIDER"):
        from .night_battery import configure

        if workflow_context.get("GITHUB_EVENT_NAME") != os.environ.get("GITHUB_EVENT_NAME"):
            raise ValueError("Unexpected battery trigger.")
        battery = configure(request, workflow_context, datetime.now(timezone.utc),
                            scheduled_night=source_only_night)
    provider = MeasuredGarmin(login, routed=plan is not None or battery is not None)
    began = time.perf_counter()
    report = {"schema_version": 1, "kind": "refresh-diagnostics",
              "correlation_id": request.request_id or str(uuid.uuid4()), "mode": request.mode,
              "scheduled": request.scheduled, "status": "complete", "stages": [],
              "started_at": datetime.now(timezone.utc).isoformat(), "source_checks": []}
    last_store = publication_store = None
    base = None
    flow_id = report["correlation_id"]

    def source_checks(result):
        if not isinstance(result, dict):
            return
        checked_at = datetime.now(timezone.utc).isoformat()
        def add(scope, checked, outcome="checked"):
            report["source_checks"].append({"scope": scope, "checked": checked,
                "checked_at": checked_at if checked else None, "outcome": outcome})
        kind = result.get("kind")
        if kind in {"latest-activity", "latest-night", "activity-repair"}:
            checked = result.get("source_checked") is True
            negative = result.get("status") in {"pending", "no_recent_activity", "no_new_activity",
                                                   "expected_activity_missing", "files_unavailable"}
            add(request.mode, checked, "checked" if checked and not negative else
                "not_ready" if checked else "not_checked" if request.repair_only else "failed")
        elif kind == "summary-window-refresh":
            if "battery_curve" in result:
                report["battery_curve"] = result["battery_curve"]
            for stream, window in result["windows"].items():
                checked = window["source_checked"]
                add(f"{stream}_summary", checked, "checked" if checked else "failed")
        elif kind == "recent-health-sync":
            if plan is not None:
                report["source_plan"] = result["source_plan"]
            report["health_validation_rejections"] = result.get("health_validation_rejections", [])
            for stream, value in result["streams"].items():
                unsupported = value.get("status") == "unsupported"
                days_checked = value.get("days_checked", 0)
                attempted = type(days_checked) is int and days_checked > 0
                requested = value.get("days_requested", days_checked)
                incomplete_admission = type(requested) is int and attempted and days_checked < requested
                checked = not unsupported and attempted and value["source_errors"] == 0
                add(stream, checked, "not_checked" if unsupported or not attempted else "failed" if not checked else
                    "not_ready" if value["days_not_ready"] or incomplete_admission else "checked")
            hr = result.get("heart_rate")
            if isinstance(hr, dict):
                states = [row["status"] for row in hr.get("source_results", [])]
                checked = bool(states) and all(state in {"stored", "garmin_not_ready"} for state in states)
                if plan is not None and checked and result["source_plan"]["heart_rate_calls"] < len(states):
                    # Stored receipts remain valid, but do not date them as fresh provider reads.
                    add("heart_rate", False, "not_checked")
                else:
                    add("heart_rate", checked, "not_checked" if not states else "failed" if not checked
                        else "not_ready" if "garmin_not_ready" in states else "checked")
        elif kind == "recent-body-sync":
            checked = result["days_checked"] > 0 and result["source_errors"] == 0
            add("body", checked, "not_checked" if not result["days_checked"] else
                "failed" if not checked else "not_ready" if result["days_not_ready"] else "checked")

    def stage(name, operation, *, storage=True, same_budget=False):
        nonlocal last_store, publication_store, startup_saved
        expects_source = name in {"refresh_summaries", "historical_health", "recent_health", "recent_body",
                                  "manual_activity", "latest_activity", "latest_night",
                                  "night_running_activities"} and not request.repair_only
        # Separate step budgets; one client/inventory and conservative bucket
        # accounting across this serial run. Custom non-R2 adapters retain
        # their factory semantics.
        store = None
        before = {}
        before_timings = {}
        calls, errors = provider.calls, provider.errors
        source_ms = provider.elapsed_ms
        started = time.perf_counter()
        entry = {"stage": name, "status": "complete"}
        try:
            store = (last_store if same_budget and last_store is not None else
                     last_store.new_stage() if isinstance(last_store, R2Store)
                     else store_factory()) if storage else None
            if store is not None:
                last_store = store
            before = dict(getattr(store, "operations", {}))
            before_timings = dict(getattr(store, "timings_ms", {}))
            if store is not None and not startup_saved:
                # Charge metadata to the first existing stage/root inventory.
                publish_start(store, startup)
                startup_saved = True
            if source_only_night and name in {"refresh_summaries", "recent_health"}:
                from .night_reference_corrections import capture
                with capture(store) as corrections:
                    result = operation(store)
                if corrections is not None and corrections.deferred:
                    report.setdefault("night_correction_admissions", []).extend(corrections.deferred)
                    report["status"] = "partial"
                    entry["status"] = "partial"
            else:
                result = operation(store)
            source_checks(result)
            references = result.get("baseline_refresh") if isinstance(result, dict) else None
            if isinstance(references, dict):
                entry["baseline_refresh"] = references
            if isinstance(references, dict) and (
                references.get("selected_remaining") or references.get("closed_remaining")
                or references.get("held_periods") or references.get("blocked")
            ):
                entry["status"] = "partial"
                report["status"] = "partial"
            if isinstance(result, dict) and result.get("status") in {
                    "partial", "pending", "idle", "files_unavailable", "coach_pending", "unsupported"}:
                entry["status"] = result["status"] if result["status"] in {"partial", "pending", "idle"} else "partial"
                if entry["status"] in {"partial", "pending"}:
                    report["status"] = "partial"
            return result
        except BaseException as error:
            from .failure_diagnostics import log_failure

            log_failure(error, stage=name)
            entry["status"] = "failed"
            report["status"] = "failed"
            if expects_source:
                report["source_checks"].append({"scope": request.mode if request.mode != "general" else name,
                    "checked": False, "checked_at": None, "outcome": "failed"})
            raise
        finally:
            # Stages share guarded inventory, retaining their own allowances.
            # Use the last established budget without starting a new inventory.
            if startup_saved and getattr(store, "write_budget_initialized", False):
                publication_store = store
            entry.update(elapsed_ms=round((time.perf_counter() - started) * 1000),
                         garmin_connectapi_calls=provider.calls - calls if provider.available or not expects_source else None,
                         garmin_connectapi_errors=provider.errors - errors if provider.available or not expects_source else None,
                         garmin_fetch_ms=round(provider.elapsed_ms - source_ms) if provider.available or not expects_source else None,
                         r2_read_ms=round(sum(getattr(store, "timings_ms", {}).get(k, 0) - before_timings.get(k, 0) for k in ("get", "head", "list")))
                             if hasattr(store, "timings_ms") else None if storage else 0,
                         r2_write_ms=round(store.timings_ms["put"] - before_timings.get("put", 0)) if hasattr(store, "timings_ms") else None if storage else 0,
                         **{f"r2_{key}_ms": round(store.timings_ms[key] - before_timings.get(key, 0)) if hasattr(store, "timings_ms")
                            and key in store.timings_ms else None if storage else 0
                            for key in ("get", "head", "list", "inventory")},
                         activity_file_import_ms=None if same_budget else getattr(store, "component_timings_ms", {}).get("activity_file_import"),
                         coach_input_ms=None if same_budget else getattr(store, "component_timings_ms", {}).get("coach_input"),
                         r2_sdk_operations={key: value - before.get(key, 0)
                                            for key, value in getattr(store, "operations", {}).items()})
            report["stages"].append(entry)

    try:
        if not morning and request.mode != "night" and not request.repair_only:
            base = stage("restore_summaries", lambda store: summary_restore.restore_with_base(
                str(data), store, flow_id=flow_id,
                allow_initial=request.mode == "general" and not request.backfill)).base
        if morning:
            options = {"source_plan": plan} if plan is not None else {}
            stage("latest_night", lambda store: night_followup.run_morning(
                store=store, login=provider.get, **options))
        elif request.mode == "activity":
            stage("latest_activity", lambda store: latest_activity.run(
                run_id=request.run_id, data_dir=str(data), lookback_days=7,
                request_id=request.request_id if startup is None else None, repair_only=request.repair_only,
                requested_activity_id=request.activity_id, expected_date=request.expected_date,
                new_activity_expected=request.new_activity_expected,
                store=store, garmin=None if request.repair_only else provider.get(), base=base, flow_id=flow_id))
        elif request.mode == "night":
            stage("latest_night", lambda store: latest_night.run(
                run_id=request.run_id, wake_date=request.wake_date,
                request_id=request.request_id if startup is None else None, store=store, garmin=provider.get()))
        else:
            if request.include_granular:
                def snapshot_baseline(_):
                    if isinstance(base, VerifiedEmptyDerivedBaseProof):
                        if (base.flow_id != flow_id or base.local_root != str(data.resolve())
                                or base.seed_hashes != (None, None)
                                or any((data / name).exists() for name in ("activities.csv", "health_daily.csv"))):
                            raise SummaryUnverified()
                        # Preserve the absent CSV pair bound by the initial
                        # proof. Only the requested manual import needs IDs.
                        baseline.parent.mkdir(parents=True, exist_ok=True)
                        baseline.write_text("[]", encoding="utf-8")
                    else:
                        manual_activity_refresh.snapshot(data / "activities.csv", baseline)

                stage("activity_baseline", snapshot_baseline, storage=False)
            if request.backfill:
                ranges = [(request.health_start, request.health_end)] if request.health_start else [
                    (f"{year:04}-01-01", f"{year:04}-12-31")
                    for year in range(int(request.backfill_end_year), int(request.backfill_start_year) - 1, -1)]
                for start, end in ranges:
                    stage("historical_health", lambda _, start=start, end=end: fetch.run(
                        skip_activities=True, data_dir=str(data), health_start=date.fromisoformat(start),
                        health_end=date.fromisoformat(end), client=provider.get()), storage=False)
                stage("export_summaries", lambda store: summary_export.publish_derived(str(data), store=store, base=base, flow_id=flow_id))
            else:
                options = {"battery_plan": battery, "battery_login": provider.get} if battery else {}
                summaries = stage("refresh_summaries", lambda store: refresh_summaries.run(
                    str(data), store=store, client=provider.get(chosen=battery.legacy if battery else None),
                    base=base, flow_id=flow_id, night_source_checks=True,
                    source_only_night=source_only_night, **options))
            stage("recent_health", lambda store: recent_health.run(
                days=3, store=store, garmin=provider.get(),
                night_references=not request.backfill and isinstance(summaries.get("signals"), dict),
                heart_rate=summaries.get("signals") if not request.backfill else None,
                source_only_night=source_only_night))
            stage("recent_body", lambda store: recent_body.run(
                max_days=3, health_csv=(data / "health_daily.csv").read_bytes(), store=store, garmin=provider.get()))
            if source_only_night:
                from .night_reference_corrections import run as correct_night_references
                from .night_running_refresh import run as complete_night_runs

                stage("night_reference_corrections", correct_night_references)
                stage("night_running_activities", lambda store: complete_night_runs(
                    summary=data / "activities.csv", store=store, garmin=provider.get(),
                    today=datetime.now(ZoneInfo(os.environ.get("HEALTH_TIMEZONE") or "UTC")).date()),
                    same_budget=True)
            if request.include_granular:
                stage("manual_activity", lambda store: manual_activity_refresh.run(
                    baseline=baseline, summary=data / "activities.csv", run_id=request.run_id,
                    store=store, garmin=provider.get()))
            # Optional source after critical work; no new stage allowance,
            # targeted/backfill/repair fetch, or component login fallback.
            if not request.backfill and not request.repair_only:
                training_config = training_configuration(os.environ)
                if training_config["status"] == "enabled":
                    stage("training_context", lambda store: training_sync.run(
                        config=training_config, store=store, garmin=provider.client), same_budget=True)
    finally:
        try:
            # As with the old !cancelled() scheduled-only step, repair derived
            # indexes after ordinary source failure, but never after Ctrl+C.
            if request.scheduled and not isinstance(sys.exception(), (KeyboardInterrupt, SystemExit)):
                result = stage("health_indexes", lambda store: health_index_reconcile.run(store=store))
                if result["status"] != "complete":
                    report["status"] = "failed"
                    raise RuntimeError("Health index reconciliation is incomplete")
        finally:
            if provider.available:
                provider.client.connectapi = provider.original
            report.update(elapsed_ms=round((time.perf_counter() - began) * 1000),
                          garmin_connectapi_available=provider.available,
                          login_ms=round(provider.login_ms) if provider.login_ms is not None else None,
                          finished_at=datetime.now(timezone.utc).isoformat())
            # Never initialize an inventory solely to publish measurements.
            _publish_diagnostics(report, store=publication_store, run_id=request.run_id,
                                 original_failure=sys.exception())
            if diagnostics_file:
                diagnostics_file.parent.mkdir(parents=True, exist_ok=True)
                temporary = diagnostics_file.with_suffix(".tmp")
                temporary.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
                temporary.replace(diagnostics_file)
            log_report("refresh-diagnostics", report)
    return report


def _workflow_bool(values, name, *, default=False):
    value = values.get(name)
    if value is None or value == "":
        return default
    if value == "true":
        return True
    if value == "false":
        return False
    raise ValueError(f"{name} must be true or false")


@safe_cli
def main(*, store_factory=R2Store, login=_login):
    parser = SafeArgumentParser(description=__doc__)
    parser.add_argument("--workflow", action="store_true", help="Read the established GitHub workflow inputs")
    parser.add_argument("--mode", choices=("general", "activity", "night"), default="general")
    parser.add_argument("--include-granular", action="store_true")
    parser.add_argument("--repair-only", action="store_true")
    parser.add_argument("--wake-date")
    parser.add_argument("--activity-id")
    parser.add_argument("--expected-date")
    parser.add_argument("--new-activity-expected", choices=("true", "false"), default="true")
    parser.add_argument("--run-id", default=str(time.time_ns()))
    parser.add_argument("--request-id")
    parser.add_argument("--health-start")
    parser.add_argument("--health-end")
    parser.add_argument("--backfill-start-year")
    parser.add_argument("--backfill-end-year")
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    parser.add_argument("--confirm-cloud-jobs-paused", action="store_true")
    parser.add_argument("--diagnostics-file", type=Path, default=Path(".granular/refresh-diagnostics.json"))
    args = parser.parse_args()
    try:
        if args.workflow:
            values = os.environ
            activity = _workflow_bool(values, "ACTIVITY_ONLY")
            night = _workflow_bool(values, "NIGHT_ONLY")
            if activity and night:
                raise ValueError("Choose one targeted mode")
            request = RefreshRequest(
                mode="activity" if activity else "night" if night else "general",
                scheduled=values.get("REFRESH_EVENT") == "schedule",
                include_granular=_workflow_bool(values, "INCLUDE_GRANULAR"),
                run_id=values["GITHUB_RUN_ID"], request_id=values.get("SYNC_REQUEST_ID") or None,
                wake_date=values.get("LATEST_WAKE_DATE") or None,
                repair_only=_workflow_bool(values, "LATEST_R2_ONLY"),
                activity_id=values.get("LATEST_ACTIVITY_ID") or None,
                expected_date=values.get("LATEST_EXPECTED_DATE") or None,
                new_activity_expected=_workflow_bool(values, "LATEST_NEW_ACTIVITY_EXPECTED", default=True),
                health_start=values.get("HEALTH_START") or None, health_end=values.get("HEALTH_END") or None,
                backfill_start_year=values.get("BACKFILL_START_YEAR") or None,
                backfill_end_year=values.get("BACKFILL_END_YEAR") or None)
        else:
            if not args.confirm_cloud_jobs_paused:
                raise ValueError("Confirm cloud Garmin jobs are paused/idle before local refresh")
            request = RefreshRequest(**{name: getattr(args, name) for name in (
                "mode", "include_granular", "run_id", "request_id", "wake_date", "activity_id",
                "expected_date", "repair_only", "health_start", "health_end",
                "backfill_start_year", "backfill_end_year")},
                new_activity_expected=args.new_activity_expected == "true")
        request.validate()
        if not args.workflow:
            prepare_environment(args.env_file)
        return run(request, data_dir=args.data_dir, diagnostics_file=args.diagnostics_file,
            workflow_context=os.environ if args.workflow else None, store_factory=store_factory, login=login)
    except (KeyError, ValueError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
