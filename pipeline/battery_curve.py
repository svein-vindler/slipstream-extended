"""Optional, single-day curve only. Inputs are verified adapter results, never credentials."""

from datetime import datetime
from zoneinfo import ZoneInfo

from .granular import json_bytes, sha256
from .r2_store import R2ReadBoundaryError
from .signal_series import (
    MAX_POINTS,
    _channel,
    _point_instant,
    _preserve_observations,
    _unambiguous_points,
)
from .sources.provider_config import validate_account


def require(valid):
    if not valid:
        raise ValueError("Unverified battery curve")


def units(columns, values, *, normalized):
    if columns is None:
        return
    require(type(columns) is list and 2 <= len(columns) <= (2 if normalized else 4))
    indices = {}
    for col in columns:
        require(type(col) is dict)
        key = col.get("bodyBatteryValueDescriptorKey")
        i = col.get("bodyBatteryValueDescriptorIndex")
        require(
            key
            in (
                "timestamp",
                "bodyBatteryLevel",
                "bodyBatteryStatus",
                "bodyBatteryVersion",
            )
            and key not in indices
            and type(i) is int
        )
        indices[key] = i
        for k in ("unit", "bodyBatteryValueDescriptorUnit", "unitOfMeasure"):
            if k in col:
                if key == "timestamp":
                    require(
                        col[k] in ("s", "ms")
                        and all((t <= 4102444800) == (col[k] == "s") for t, _ in values)
                    )
                if key == "bodyBatteryLevel":
                    require(col[k] == "points")
    require(set(indices.values()) == set(range(len(columns))))
    require("timestamp" in indices and "bodyBatteryLevel" in indices)
    if normalized:
        require(indices == {"timestamp": 0, "bodyBatteryLevel": 1})


def prepare(day, rows, provider, connect, selected, timezone):
    require(validate_account(connect) == validate_account(selected))
    require(provider in ("connect", "personal") and timezone == "Europe/Oslo")
    require(type(rows) is list and len(rows) <= 1)
    if not rows:
        return None, {"status": "absent", "ambiguous_instants": 0}
    raw = rows[0]
    require(type(raw) is dict and not {"error", "errors", "errorCode"}.intersection(raw))
    require(
        all(
            raw.get(k, "points") == "points"
            for k in ("unit", "bodyBatteryUnit", "bodyBatteryLevelUnit")
        )
    )
    values = raw.get("bodyBatteryValuesArray")
    require(type(values) is list and len(values) <= MAX_POINTS)
    require(
        all(
            type(p) is list
            and len(p) == 2
            and type(p[0]) is int
            and (p[1] is None or type(p[1]) is int and 0 <= p[1] <= 100)
            for p in values
        )
    )
    columns = raw.get("bodyBatteryValueDescriptorDTOList")
    units(columns, values, normalized=True)
    if provider == "personal":
        meta = raw.get("_slipstream_source")
        require(type(meta) is dict and meta.get("provider") == "personal" and columns is not None)
        require(type(meta.get("adapter_version")) is int and meta["adapter_version"] == 1)
        require(
            type(meta.get("chunks")) is int
            and meta["chunks"] == 288
            and meta.get("sampling") == "interval_extrema"
        )
        units(meta.get("value_descriptors"), values, normalized=False)
    else:
        require("_slipstream_source" not in raw)
    require(any(raw.get(k) == day for k in ("date", "calendarDate")))
    require(all(raw.get(k, day) == day for k in ("date", "calendarDate", "summaryDate")))
    zone = ZoneInfo(timezone)
    groups = {}
    last = 0
    for t, v in values:
        ms = t * 1000 if t <= 4102444800 else t
        require(946684800000 <= ms <= 4102444800000 and ms >= last)
        require(datetime.fromtimestamp(ms // 1000, zone).date().isoformat() == day)
        groups.setdefault(ms, set()).add(v)
        last = ms
    # Classify before _channel removes nulls. Never manufacture a zero.
    bad = {t for t, levels in groups.items() if len(levels) > 1}
    channel = _channel(day, "body_battery", raw)
    sampling = "interval_extrema" if provider == "personal" else "resolution_unverified"
    channel["readings"] = [
        dict(p, source_provider=provider, source_sampling=sampling)
        for p in channel["readings"]
        if _point_instant(p) not in bad
    ]
    if not channel["readings"]:
        return None, {
            "status": "ambiguous" if bad else "empty",
            "ambiguous_instants": len(bad),
        }
    require(channel["status"] == "available")
    channel.pop("source_provider", None)
    channel.pop("source_sampling", None)
    channel.update(
        latest_curve_provider=provider,
        latest_curve_sampling=sampling,
        source_sha256=sha256(
            json_bytes(["battery-curve-v1", provider, sampling, channel["source_sha256"]])
        ),
    )
    if bad:
        channel["quality_flags"].extend(
            [
                "conflicting_source_observations",
                "partial_source",
                "source_completeness_unknown",
            ]
        )
    return channel, {"status": "observed", "ambiguous_instants": len(bad)}


def merge(channel, previous, conflicts):
    if previous.get("status") == "available":
        points = previous["readings"]
        if previous.get("unit") != "points" or not 0 < len(points) <= MAX_POINTS:
            raise R2ReadBoundaryError("schema_unverified")
        _, duplicates, ambiguous, invalid = _unambiguous_points(points, derived=True)
        if duplicates or ambiguous or invalid:
            raise R2ReadBoundaryError("schema_unverified")
    result = _preserve_observations(channel, previous)
    if result is previous:
        return previous
    result["source_composition"]["conflicting_source_timestamps"] = conflicts
    for p in result["readings"]:
        if "source_provider" not in p:
            # Only an explicit legacy Personal source can be inferred, never an unmarked origin.
            known = (
                previous.get("source_provider") == "personal"
                and p.get("source_revision") is not None
                and p["source_revision"] == previous.get("source_sha256")
            )
            p["source_provider"] = "personal" if known else "unknown"
            p["source_sampling"] = (
                "interval_extrema"
                if known and previous.get("source_sampling") == "interval_extrema"
                else "resolution_unverified"
            )
    return result
