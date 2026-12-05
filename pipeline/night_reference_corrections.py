"""Exact prior-product corrections after the existing nightly source phase.

The separate bounded post is not a second refresh queue. Source and product
authority, unknown-write holds and publication remain with the normal producer.
"""

from __future__ import annotations

import copy
import gzip
import hashlib
import os
import re
import time
import zlib
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from . import night_baseline_refresh as refresh
from . import rolling_night_references as rolling
from .native_night import NativeNightReader, add_readings, empty_channel, finish
from .night_products import canonical, normalize_args, storage_key
from .r2_store import _opaque_revision

KEY = "health/night-products/v1/night-corrections.json"
MAX_BYTES = 262144
MAX_TARGETS = 70
# One endpoint, at most ten products, including a COLD complete annual window.
# Bucket, write, byte, transport and publication guards remain unchanged.
LIMITS = {"get": 1600, "list": 300, "put": 250}
SECONDS = 900


def _hash(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def _args(row):
    end = date.fromisoformat(row["endpoint"])
    return normalize_args(
        period="custom",
        channel=row["channel"],
        end_date=end.isoformat(),
        start_date=(end - timedelta(days=row["window_days"] - 1)).isoformat(),
    )


def _name(row):
    return f"rolling/{row['window_days']}/{row['endpoint']}/{row['channel']}"


def _validate_target(row):
    refresh.require(
        isinstance(row, dict)
        and set(row) == {"endpoint", "window_days", "channel", "wake_dates", "triggers"},
        "Correction target schema",
    )
    refresh.require(
        type(row["window_days"]) is int
        and row["window_days"] in rolling.WINDOWS
        and row["channel"] in rolling.CHANNELS,
        "Correction target selection",
    )
    args = _args(row)
    refresh.require(
        isinstance(row["wake_dates"], list)
        and 1 <= len(row["wake_dates"]) <= 3
        and row["wake_dates"] == sorted(set(row["wake_dates"]))
        and all(
            isinstance(wake, str)
            and date.fromisoformat(wake).isoformat() == wake
            and args["start_date"] <= wake <= args["end_date"]
            for wake in row["wake_dates"]
        ),
        "Correction affected wake dates",
    )
    refresh.require(
        isinstance(row["triggers"], dict) and set(row["triggers"]) == set(row["wake_dates"]),
        "Correction per-wake source provenance",
    )
    for wake, triggers in row["triggers"].items():
        refresh.require(
            isinstance(triggers, list) and 1 <= len(triggers) <= 28, "Correction trigger capacity"
        )
        for trigger in triggers:
            refresh.require(
                isinstance(trigger, dict)
                and set(trigger) == {"key", "sha256", "revision"}
                and re.fullmatch("[a-f0-9]{64}", trigger["sha256"]) is not None
                and _opaque_revision(trigger["revision"]) is not None,
                "Correction trigger proof",
            )
            kind, source_day = refresh._source(trigger["key"])
            refresh.require(
                abs((date.fromisoformat(wake) - date.fromisoformat(source_day)).days)
                <= (4 if kind == "signals" else 0),
                "Correction trigger wake calendar",
            )


def _validate(value, target, timezone):
    refresh.require(
        isinstance(value, dict)
        and set(value)
        == {
            "schema",
            "kind",
            "target",
            "timezone",
            "pending",
            "source_intent",
            "inflight",
            "last_completed",
        }
        and value["schema"] == 1
        and value["kind"] == "night-reference-corrections"
        and value["target"] == target
        and value["timezone"] == timezone
        and isinstance(value["pending"], dict)
        and len(value["pending"]) <= MAX_TARGETS
        and isinstance(value["last_completed"], list)
        and len(value["last_completed"]) <= 10,
        "Correction post identity/capacity",
    )
    for name, row in value["pending"].items():
        _validate_target(row)
        refresh.require(name == _name(row), "Correction target identity")
    # An unfinished source or publication operation is evidence of an unknown
    # attempt, never permission for a new write or an automatic retry.
    for name in ("source_intent", "inflight"):
        marker = value[name]
        refresh.require(
            marker is None or isinstance(marker, dict) and bool(marker),
            "Correction operation marker",
        )
    return value


def _read(store, timezone):
    from .rolling_reference_cli import _target

    target = _target(store)
    before = refresh._snapshot(store, KEY, MAX_BYTES)
    value = (
        refresh._decode(before.data, MAX_BYTES)
        if before
        else {
            "schema": 1,
            "kind": "night-reference-corrections",
            "target": target,
            "timezone": timezone,
            "pending": {},
            "source_intent": None,
            "inflight": None,
            "last_completed": [],
        }
    )
    return _validate(value, target, timezone), before


def _save(store, value, before):
    _validate(value, value["target"], value["timezone"])
    body = canonical(value).encode()
    refresh.require(len(body) <= MAX_BYTES, "Correction post byte capacity")
    return refresh._cas(store, KEY, body, before)


def _wake_coverage(value, wakes):
    present = {item["wake_date"] for item in value["source_manifest"]}
    excluded = {item["wake_date"]: item for item in value["excluded"]}
    included = [wake for wake in wakes if wake in present and wake not in excluded]
    return {
        "included_wake_dates": included,
        "excluded_wake_dates": [
            excluded.get(wake, {"wake_date": wake, "reason": "not_in_source_manifest"})
            for wake in wakes
            if wake not in included
        ],
    }


def _qualified_product(snapshot, args):
    if snapshot is None:
        return False
    try:
        value = refresh._decode(refresh.decode_product_snapshot(snapshot))
    except (
        ValueError,
        UnicodeError,
        refresh.BaselineRefreshStop,
        gzip.BadGzipFile,
        EOFError,
        zlib.error,
    ):
        return False
    return (
        value.get("kind") == "night-baseline"
        and value.get("method_version") == "night-baseline-v1"
        and value.get("args") == args
        and value.get("args_sha256") == _hash(args)
        and isinstance(value.get("source_manifest"), list)
        and value.get("source_identity") == _hash(value["source_manifest"])
        and value.get("unit") == ("bpm" if args["channel"] == "heart_rate" else "ms")
        and type(value.get("contributing_nights")) is int
        and value.get("nights_requested")
        == (date.fromisoformat(args["end_date"]) - date.fromisoformat(args["start_date"])).days + 1
        and 0 <= value["contributing_nights"] <= value["nights_requested"]
        and isinstance(value.get("excluded"), list)
        and all(
            isinstance(item, dict) and isinstance(item.get("wake_date"), str)
            for item in value["excluded"]
        )
    )


def _sleep_basis(value):
    if value is None:
        return None
    fields = (
        "sleep_start_gmt",
        "sleep_end_gmt",
        "sleep_start_local",
        "sleep_end_local",
        "sleep_start_garmin_local",
        "sleep_end_garmin_local",
        "actual_night_timezone",
        "confirmed",
        "stages",
        "quality_flags",
    )
    return {
        **{name: value.get(name) for name in fields},
        "sleep_seconds": value.get("summary", {}).get("sleep_seconds"),
    }


def _raw_channel(kind, value):
    value = value or {}
    return (
        value.get("channels", {}).get("heart_rate", {}).get("readings", [])
        if kind == "signals"
        else value.get("readings", [])
    )


def _points(kind, value, start, end):
    channel = empty_channel("ms" if kind == "hrv" else "bpm")
    add_readings(channel, _raw_channel(kind, value), kind == "hrv", start, end)
    finish(channel, start, end, kind != "hrv")
    return (
        [(p["timestamp_utc"], p["value"]) for p in channel["points"]],
        [
            channel["quality"][name]
            for name in ("invalid", "ambiguous_time", "conflicting_timestamps")
        ],
    )


class _SourceReadReserve:
    """Optional discovery cannot consume the three normal source readbacks."""

    def __init__(self, io):
        self.io = io

    def get_snapshot(self, key, *, max_bytes):
        self.io.require_capacity("get", 4)
        return self.io.get_snapshot(key, max_bytes=max_bytes)

    def __getattr__(self, name):
        return getattr(self.io, name)


class _Capture:
    def __init__(self, today, timezone):
        self.today, self.timezone = today, timezone
        self.first = (date.fromisoformat(today) - timedelta(days=2)).isoformat()
        self.windows = {}
        self.deferred = []

    def defer(self, targets, reason, key, sha256):
        self.deferred.append(
            {
                "status": "not_admitted",
                "reason": reason,
                "targets": copy.deepcopy(targets),
                "discovery_scope": {
                    "first_wake": self.first,
                    "last_wake": (date.fromisoformat(self.today) - timedelta(days=1)).isoformat(),
                    "windows": list(rolling.WINDOWS),
                    "eligibility": "verified_existing" if targets else "not_evaluated",
                },
                "source_key": key,
                "source_sha256": sha256,
                "source_commit": None,
            }
        )

    def committed(self, key, after):
        for event in self.deferred:
            if event["source_key"] == key:
                event["source_commit"] = {
                    "revision": after.revision,
                    "sha256": hashlib.sha256(after.data).hexdigest(),
                }

    def _window(self, io, wake):
        if wake not in self.windows:
            reader = NativeNightReader(io, timezone=self.timezone)
            _, start, end, source_days = reader._night_source_plan(wake)
            self.windows[wake] = (start, end, source_days) if start and end else None
        return self.windows[wake]

    def plan(self, io, queue, kind, day, previous, incoming, source_key, source_sha256):
        if "rolling" not in queue:
            return None
        if kind in {"sleep", "hrv"} and not self.first <= day < self.today:
            return None
        if kind == "signals" and _raw_channel(kind, previous) == _raw_channel(kind, incoming):
            return None
        changed = {}
        if kind == "sleep":
            if _sleep_basis(previous) != _sleep_basis(incoming):
                changed[day] = set(rolling.CHANNELS)
            self.windows.pop(day, None)
        else:
            wakes = (
                [day]
                if kind == "hrv"
                else [
                    (date.fromisoformat(self.first) + timedelta(days=i)).isoformat()
                    for i in range(2)
                ]
            )
            for wake in wakes:
                window = self._window(io, wake)
                if (
                    window
                    and (kind != "signals" or day in window[2])
                    and _points(kind, previous, *window[:2]) != _points(kind, incoming, *window[:2])
                ):
                    changed[wake] = {"hrv" if kind == "hrv" else "heart_rate"}
        if not changed:
            return None
        targets = {}
        for n in rolling.WINDOWS:
            for wake, channels in changed.items():
                for first, last in rolling.intersect(
                    rolling._window_eligible(queue, n),
                    wake,
                    (date.fromisoformat(self.today) - timedelta(days=1)).isoformat(),
                ):
                    for offset in range(
                        (date.fromisoformat(last) - date.fromisoformat(first)).days + 1
                    ):
                        endpoint = (date.fromisoformat(first) + timedelta(days=offset)).isoformat()
                        for channel in channels:
                            row = {
                                "endpoint": endpoint,
                                "window_days": n,
                                "channel": channel,
                                "wake_dates": [wake],
                            }
                            args = _args(row)
                            before = refresh._snapshot(io, storage_key(args))
                            if before is None:
                                continue
                            if not _qualified_product(before, args):
                                self.defer(
                                    {_name(row): row},
                                    "existing_product_unqualified",
                                    source_key,
                                    source_sha256,
                                )
                                continue
                            name = _name(row)
                            if name in targets:
                                row["wake_dates"] = sorted(
                                    set(targets[name]["wake_dates"] + [wake])
                                )
                            targets[name] = row
        if not targets:
            return None
        state, before = _read(io, self.timezone)
        refresh.require(
            state["source_intent"] is None and state["inflight"] is None,
            "Recorded unknown correction operation remains HOLD",
        )
        if len(set(state["pending"]) | set(targets)) > MAX_TARGETS:
            self.defer(targets, "correction_post_capacity", source_key, source_sha256)
            return None
        intent = copy.deepcopy(state)
        intent["source_intent"] = {"key": source_key, "sha256": source_sha256, "targets": targets}
        # Price both post writes before any source intent. The SDK bounds an
        # opaque revision to 1024 ASCII characters; JSON escaping can double it.
        # No invented revision is stored or used as source/publication proof.
        ready = copy.deepcopy(state)
        ready["last_completed"] = [
            item for item in ready["last_completed"] if item["name"] not in targets
        ]
        extra_bytes = 0
        proof_bytes = (
            len(canonical({"key": source_key, "sha256": source_sha256, "revision": ""}).encode())
            + 2048
            + 1
        )
        for name, row in targets.items():
            previous = ready["pending"].get(name)
            provenance = copy.deepcopy(previous["triggers"]) if previous else {}
            for wake in row["wake_dates"]:
                if len(provenance.setdefault(wake, [])) >= 28:
                    self.defer(targets, "correction_post_capacity", source_key, source_sha256)
                    return None
                extra_bytes += proof_bytes
            if len(provenance) > 3:
                self.defer(targets, "correction_post_capacity", source_key, source_sha256)
                return None
            ready["pending"][name] = {
                **row,
                "wake_dates": sorted(provenance),
                "triggers": provenance,
            }
        # Keep room for the finite endpoint marker and ten exact readback
        # receipts (including their bounded revisions and per-wake coverage).
        if (
            max(len(canonical(intent).encode()), len(canonical(ready).encode()) + extra_bytes)
            + 65536
            > MAX_BYTES
        ):
            self.defer(targets, "correction_post_capacity", source_key, source_sha256)
            return None
        return {"state": intent, "before": before, "targets": targets}

    def begin(self, io, plan):
        plan["before"] = _save(io, plan["state"], plan["before"])

    def confirm(self, io, plan, source_key, after):
        state = plan["state"]
        trigger = {
            "key": source_key,
            "revision": after.revision,
            "sha256": hashlib.sha256(after.data).hexdigest(),
        }
        for name, row in plan["targets"].items():
            previous = state["pending"].get(name)
            provenance = copy.deepcopy(previous["triggers"]) if previous else {}
            for wake in row["wake_dates"]:
                known = {_hash(item): item for item in provenance.get(wake, [])}
                known[_hash(trigger)] = trigger
                provenance[wake] = [known[key] for key in sorted(known)]
            state["pending"][name] = {
                **row,
                "wake_dates": sorted(provenance),
                "triggers": provenance,
            }
        state["source_intent"] = None
        state["last_completed"] = [
            item for item in state["last_completed"] if item["name"] not in plan["targets"]
        ]
        _save(io, state, plan["before"])


@contextmanager
def capture(store, *, today=None, timezone=None):
    timezone = timezone or os.environ.get("HEALTH_TIMEZONE")
    refresh.require(
        getattr(store, "_night_correction_capture", None) is None, "Nested correction capture"
    )
    if timezone is None:
        yield
        return
    today = today or datetime.now(UTC).astimezone(ZoneInfo(timezone)).date().isoformat()
    store._night_correction_capture = _Capture(today, timezone)
    try:
        yield store._night_correction_capture
    finally:
        del store._night_correction_capture


def run(store, *, today=None, timezone=None):
    """Drain only one exact previously-published endpoint; retain all known rest."""
    timezone = timezone or os.environ.get("HEALTH_TIMEZONE")
    if timezone is None:
        return {"status": "partial", "baseline_refresh": {"selected_remaining": None}}
    today = today or datetime.now(UTC).astimezone(ZoneInfo(timezone)).date().isoformat()
    state, before = _read(store, timezone)
    if state["source_intent"] is not None or state["inflight"] is not None:
        raise refresh.RecordedSourceHold("Recorded unknown correction operation remains HOLD")
    if not state["pending"]:
        return {
            "status": "complete",
            "baseline_refresh": {"status": "not_run", "selected_remaining": 0},
        }
    endpoint = min(row["endpoint"] for row in state["pending"].values())
    selected = [row for row in state["pending"].values() if row["endpoint"] == endpoint]
    if any(
        not _qualified_product(refresh._snapshot(store, storage_key(_args(row))), _args(row))
        for row in selected
    ):
        return {
            "status": "partial",
            "baseline_refresh": {
                "status": "bounded_pending",
                "selected_remaining": len(state["pending"]),
                "known_blocked_products": True,
            },
        }
    from .morning_source_cache import MorningSourceCache
    from .rolling_reference_cli import _target

    # Read/seed only. Historical endpoints never replace the morning derivative.
    cached = MorningSourceCache(store, _target(store), timezone, today, None)
    snapshots = cached.snapshots
    totals = {"products_written": 0, "products_unchanged": 0}
    started = time.monotonic()
    refresh.require(
        getattr(store, "_night_baseline_component_limits", None) is None,
        "Correction phase budget ownership",
    )
    store._night_baseline_component_limits = dict(LIMITS)
    store._night_correction_deadline = started + SECONDS
    try:
        for _ in range(2):
            targets = {
                name: row for name, row in state["pending"].items() if row["endpoint"] == endpoint
            }
            if not targets or time.monotonic() >= started + SECONDS:
                break
            if not store.can_write_group(attempts=2, byte_count=2 * MAX_BYTES):
                break  # Known capacity before a marker is not an unknown write.
            # Durable marker before a product phase. Any exception/unknown keeps
            # it, including a native/proof/CAS failure; no blind restart.
            state["inflight"] = {"targets": sorted(targets), "endpoint": endpoint}
            before = _save(store, state, before)
            result = refresh.refresh_pending(
                store,
                today=today,
                timezone=timezone,
                max_periods=8,
                period_names=set(),
                rolling_endpoints=[endpoint],
                rolling_windows=sorted({row["window_days"] for row in targets.values()}),
                rolling_targets=targets,
                reserve_writes=2,
                snapshot_cache=snapshots,
                batch_local_preparation=True,
            )
            for receipt in result["verified_products"]:
                state["pending"].pop(receipt["name"])
            completed = {
                item["name"]: item
                for item in state["last_completed"]
                if item["args"]["end_date"] == endpoint
            }
            completed.update({item["name"]: item for item in result["verified_products"]})
            state["last_completed"] = [completed[name] for name in sorted(completed)]
            state["inflight"] = None
            before = _save(store, state, before)
            for name in totals:
                totals[name] += result[name]
            if not result["verified_products"] or result.get("budget_deferred"):
                break
    finally:
        del store._night_baseline_component_limits
        del store._night_correction_deadline
    remaining = len(state["pending"])
    excluded_wakes = sum(len(item["excluded_wake_dates"]) for item in state["last_completed"])
    return {
        "status": "partial" if remaining or excluded_wakes else "complete",
        "baseline_refresh": {
            "status": "bounded_pending" if remaining else "complete",
            "selected_remaining": remaining,
            "excluded_changed_wakes": excluded_wakes,
            **totals,
            "source_cache": {"status": cached.status, "written": False},
        },
    }
