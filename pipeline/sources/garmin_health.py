"""Fetch Garmin health summaries, optionally retaining existing signal curves."""

from __future__ import annotations

import sys
import time
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from typing import Any

from .garmin import _login
from .garmin_policy import GarminReadOnlyViolation
from .training_readiness import ReadinessRead


def _days(start: date, end: date):
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


def _chunks(start: date, end: date, size: int = 28):
    current = start
    while current <= end:
        chunk_end = min(current + timedelta(days=size - 1), end)
        yield current, chunk_end
        current = chunk_end + timedelta(days=1)


def _first(mapping: dict[str, Any], *keys: str):
    for key in keys:
        value = mapping.get(key)
        if value is not None and value != "":
            return value
    return None


def _number(value: Any, digits: int = 1):
    if value is None or value == "":
        return None
    try:
        result = round(float(value), digits)
    except (TypeError, ValueError):
        return None
    return int(result) if result == int(result) else result


def _date_of(row: dict[str, Any]):
    return _first(row, "calendarDate", "date", "summaryDate")


def _call(label: str, fn: Callable[[], Any], pause: float, diagnostics: dict | None = None):
    """Retry rate limits, while allowing unavailable metrics to be skipped."""
    delays = (30, 60, 120)
    for attempt in range(len(delays) + 1):
        try:
            if diagnostics is not None:
                diagnostics["sdk_calls"] = diagnostics.get("sdk_calls", 0) + 1
            result = fn()
            if pause:
                time.sleep(pause)
            return result
        except Exception as exc:  # garminconnect exposes several exception types
            from ..failure_diagnostics import log_failure

            log_failure(exc, stage="garmin_health", operation="read")
            from .garmin_personal import PersonalSourceError

            if isinstance(exc, (PersonalSourceError, GarminReadOnlyViolation)):
                raise
            rate_limited = "TooManyRequests" in type(exc).__name__ or "429" in str(exc)
            if rate_limited and attempt < len(delays):
                wait = delays[attempt]
                print(f"[garmin-health] rate limited; waiting {wait}s", file=sys.stderr)
                time.sleep(wait)
                continue
            if diagnostics is not None:
                diagnostics["source_errors"] = diagnostics.get("source_errors", 0) + 1
            print("[garmin-health] skipped source request: operation_failed", file=sys.stderr)
            return None
    return None


def _heart_values(raw: dict[str, Any]):
    values = []
    for item in raw.get("heartRateValues") or []:
        value = item[1] if isinstance(item, (list, tuple)) and len(item) > 1 else None
        number = _number(value)
        if number is not None and number > 0:
            values.append(number)
    return values


def _sleep_fields(raw: dict[str, Any]):
    dto = raw.get("dailySleepDTO") if isinstance(raw.get("dailySleepDTO"), dict) else raw
    scores = dto.get("sleepScores") if isinstance(dto.get("sleepScores"), dict) else {}
    overall = scores.get("overall") if isinstance(scores.get("overall"), dict) else {}
    return {
        "Sleep Seconds": _first(dto, "sleepTimeSeconds", "sleepSeconds", "totalSleepSeconds"),
        "Deep Sleep Seconds": _first(dto, "deepSleepSeconds", "deepSeconds"),
        "Light Sleep Seconds": _first(dto, "lightSleepSeconds", "lightSeconds"),
        "REM Sleep Seconds": _first(dto, "remSleepSeconds", "remSeconds"),
        "Awake Sleep Seconds": _first(dto, "awakeSleepSeconds", "awakeSeconds"),
        "Sleep Score": dto["sleepScore"] if dto.get("sleepScore") is not None else overall.get("value"),
    }


def _hrv_rows(raw: Any):
    if isinstance(raw, list):
        return raw
    if not isinstance(raw, dict):
        return []
    for key in ("hrvSummaries", "hrvSummaryList", "dailyHrvSummaries"):
        if isinstance(raw.get(key), list):
            return raw[key]
    summary = raw.get("hrvSummary")
    return [summary] if isinstance(summary, dict) else []


def _weight_kg(value: Any):
    number = _number(value, 3)
    if number is None:
        return None
    return _number(number / 1000, 3) if number > 500 else number


def _weight_rows(raw: Any):
    """Normalize both legacy weigh-in rows and Garmin's daily summaries."""
    if not isinstance(raw, dict):
        return []
    items = (
        raw.get("dateWeightList")
        or raw.get("weightList")
        or raw.get("dailyWeightSummaries")
        or []
    )
    if raw.get("_slipstream_source", {}).get("weight_unit") == "kg":
        grouped = {}
        for item in items:
            if isinstance(item, dict):
                grouped.setdefault(_date_of(item), []).append(item)
        result = []
        for day, values in grouped.items():
            if len(values) == 1:
                result.append((day, _number(values[0].get("weight"), 3)))
                continue
            timed = []
            for item in values:
                value = item.get("timestampGMT")
                try:
                    if not isinstance(value, str) or not ("T" in value or " " in value):
                        raise ValueError("Missing explicit GMT measurement clock")
                    instant = datetime.fromisoformat(value.replace("Z", "+00:00"))
                    if instant.tzinfo is None:
                        instant = instant.replace(tzinfo=timezone.utc)
                    timed.append((instant, _number(item.get("weight"), 3)))
                except ValueError:
                    timed = []
                    break
            latest = max((value[0] for value in timed), default=None)
            weights = {value for instant, value in timed if instant == latest}
            result.append((day, next(iter(weights)) if len(weights) == 1 else None))
        return result
    normalized = []
    for item in items:
        if not isinstance(item, dict):
            continue
        latest = item.get("latestWeight")
        detail = latest if isinstance(latest, dict) else item
        day = _date_of(detail) or _date_of(item)
        value = _first(detail, "weight", "value")
        if value is None:
            value = _first(item, "latestWeightValue", "maxWeight", "minWeight")
        explicit_kg = raw.get("_slipstream_source", {}).get("weight_unit") == "kg"
        normalized.append((day, _number(value, 3) if explicit_kg else _weight_kg(value)))
    return normalized


def fetch(
    start: date,
    end: date,
    *,
    request_pause: float = 0.15,
    client=None,
    diagnostics: dict | None = None,
    signal_sink: Callable[[str, str, Any], None] | None = None,
    collect_stress: bool = False,
    battery_reply: Callable[[str, str, Any], None] | None = None,
) -> list[dict[str, object]]:
    if start > end:
        raise ValueError("health start date cannot be after end date")
    g = client or _login()
    from .provider_capabilities import capabilities_for

    supported = capabilities_for(g)
    rows: dict[str, dict[str, object]] = {}

    def call(label, fn, pause):
        failures = diagnostics.get("source_errors", 0) if diagnostics is not None else 0
        result = _call(label, fn, pause, diagnostics)
        expected = (list, dict) if label == "HRV" else (list,) if label in {"steps", "sleep", "Body Battery"} else (dict,)
        if not isinstance(result, expected) and diagnostics is not None and diagnostics.get("source_errors", 0) == failures:
            diagnostics["source_errors"] = failures + 1
        requested_day = label.rsplit(" ", 1)[-1]
        if isinstance(result, dict) and len(requested_day) == 10:
            objects = [result]
            if isinstance(result.get("dailySleepDTO"), dict):
                objects.append(result["dailySleepDTO"])
            if any(item.get(key) is not None and str(item[key])[:10] != requested_day
                   for item in objects for key in ("calendarDate", "summaryDate")):
                if diagnostics is not None:
                    diagnostics["invalid_dates"] = diagnostics.get("invalid_dates", 0) + 1
                return {}
        return result

    def merge(day: Any, values: dict[str, Any]):
        day = str(day or "")[:10]
        try:
            valid_day = date.fromisoformat(day)
        except ValueError:
            if diagnostics is not None:
                diagnostics["invalid_dates"] = diagnostics.get("invalid_dates", 0) + 1
            return
        if not start <= valid_day <= end:
            if diagnostics is not None:
                diagnostics["invalid_dates"] = diagnostics.get("invalid_dates", 0) + 1
            return
        clean = {key: value for key, value in values.items() if value is not None and value != ""}
        if not day or not clean:
            return
        rows.setdefault(day, {"Date": day, "Source": "garmin"}).update(clean)

    for chunk_start, chunk_end in _chunks(start, end):
        first, last = chunk_start.isoformat(), chunk_end.isoformat()

        for item in call(
            "steps",
            lambda first=first, last=last: g.get_daily_steps(first, last),
            request_pause,
        ) or []:
            if isinstance(item, dict):
                merge(_date_of(item), {"Steps": _first(item, "totalSteps", "steps")})

        for item in call(
            "sleep",
            lambda first=first, last=last: g.get_sleep_daily(first, last),
            request_pause,
        ) or []:
            if isinstance(item, dict):
                merge(_date_of(item), _sleep_fields(item))

        for item in _hrv_rows(call(
            "HRV",
            lambda first=first, last=last: g.get_hrv_data_range(first, last),
            request_pause,
        )):
            if isinstance(item, dict):
                merge(_date_of(item), {
                    "HRV Weekly Average": _first(item, "weeklyAvg", "weeklyAverage"),
                    "HRV Last Night Average": _first(item, "lastNightAvg", "lastNightAverage"),
                    "HRV Status": item.get("status"),
                })

        battery = call(
            "Body Battery",
            lambda first=first, last=last: g.get_body_battery(first, last),
            request_pause,
        )
        if battery_reply is not None:
            battery_reply(first, last, battery)
        for item in battery or []:
            if not isinstance(item, dict):
                continue
            if signal_sink is not None and start.isoformat() <= str(_date_of(item) or "") <= end.isoformat():
                signal_sink(str(_date_of(item)), "body_battery", item)
            samples = [
                _number(sample[1]) for sample in item.get("bodyBatteryValuesArray") or []
                if isinstance(sample, (list, tuple)) and len(sample) > 1
                and _number(sample[1]) is not None and _number(sample[1]) >= 0
            ]
            highest = _first(item, "highest", "bodyBatteryHighestValue")
            lowest = _first(item, "lowest", "bodyBatteryLowestValue")
            merge(_date_of(item), {
                "Body Battery Highest": highest if highest is not None else (max(samples) if samples else None),
                "Body Battery Lowest": lowest if lowest is not None else (min(samples) if samples else None),
                "Body Battery Charged": _first(item, "charged", "bodyBatteryChargedValue"),
                "Body Battery Drained": _first(item, "drained", "bodyBatteryDrainedValue"),
            })

        weights = call(
            "weight",
            lambda first=first, last=last: g.get_weigh_ins(first, last),
            request_pause,
        ) or {}
        for weight_day, weight_kg in _weight_rows(weights):
            merge(weight_day, {"Weight KG": weight_kg})

    total_days = (end - start).days + 1
    for index, current in enumerate(_days(start, end), start=1):
        day = current.isoformat()
        if index == 1 or index % 30 == 0 or index == total_days:
            print(f"[garmin-health] daily summaries {index}/{total_days}", file=sys.stderr)

        stats = call(f"daily stats {day}", lambda d=day: g.get_stats(d), request_pause) or {}
        if isinstance(stats, dict):
            merge(day, {
                "Steps": _first(stats, "totalSteps", "steps"),
                "Resting Heart Rate": stats.get("restingHeartRate"),
                "Minimum Heart Rate": stats.get("minHeartRate"),
                "Maximum Heart Rate": stats.get("maxHeartRate"),
                "Body Battery Highest": stats.get("bodyBatteryHighestValue"),
                "Body Battery Lowest": stats.get("bodyBatteryLowestValue"),
                "Body Battery Charged": stats.get("bodyBatteryChargedValue"),
                "Body Battery Drained": stats.get("bodyBatteryDrainedValue"),
                "Average Stress": stats.get("averageStressLevel"),
                "Maximum Stress": stats.get("maxStressLevel"),
                "Stress Duration Seconds": stats.get("stressDuration"),
            })

        sleep = (call(f"sleep details {day}", lambda d=day: g.get_sleep_data(d), request_pause) or {}
                 if supported["sleep_stages"] else {})
        if isinstance(sleep, dict):
            dto = sleep.get("dailySleepDTO") if isinstance(sleep.get("dailySleepDTO"), dict) else sleep
            merge(_date_of(dto) or day, _sleep_fields(sleep))

        heart = call(f"heart rate {day}", lambda d=day: g.get_heart_rates(d), request_pause) or {}
        if signal_sink is not None:
            signal_sink(day, "heart_rate", heart)
        if isinstance(heart, dict):
            values = _heart_values(heart)
            minimum = heart.get("minHeartRate")
            maximum = heart.get("maxHeartRate")
            merge(day, {
                "Resting Heart Rate": heart.get("restingHeartRate"),
                "Minimum Heart Rate": minimum if minimum is not None else (min(values) if values else None),
                "Maximum Heart Rate": maximum if maximum is not None else (max(values) if values else None),
                "Average Heart Rate": _number(sum(values) / len(values), 1) if values else None,
            })

        respiration = call(f"respiration {day}", lambda d=day: g.get_respiration_data(d), request_pause) or {}
        if isinstance(respiration, dict):
            merge(day, {
                "Average Respiration": _first(respiration, "avgWakingRespirationValue", "averageRespirationValue", "avgRespirationValue"),
                "Lowest Respiration": _first(respiration, "lowestRespirationValue", "minRespirationValue"),
                "Highest Respiration": _first(respiration, "highestRespirationValue", "maxRespirationValue"),
            })

    if collect_stress and signal_sink is not None:
        stress = {"source_attempts": 0, "fitness_http_attempts": 0,
                  "component_auth_http_attempts": 0, "body_bytes": 0, "elapsed_ms": 0.0,
                  "source_errors": 0, "responses_closed": 0, "status": "unsupported_client"}
        method = getattr(g, "get_stress_data", None)
        if not supported["raw_stress"]:
            stress["status"] = "unsupported"
        elif callable(method):
            stress["status"] = "checked"
            # Exactly two newest calendar dates at most. No range/backfill or retry.
            for offset in reversed(range(min(2, total_days))):
                day = (end - timedelta(days=offset)).isoformat()
                stress["source_attempts"] += 1
                if diagnostics is not None:
                    diagnostics["sdk_calls"] = diagnostics.get("sdk_calls", 0) + 1
                try:
                    result = method(day)
                except GarminReadOnlyViolation:
                    raise
                except Exception as _diagnostic_error:
                    from ..failure_diagnostics import log_failure

                    log_failure(_diagnostic_error, stage="garmin_health", operation="read")
                    stress["source_errors"] += 1
                    signal_sink(day, "stress", None)
                    continue
                if not isinstance(result, ReadinessRead):
                    stress["source_errors"] += 1
                    signal_sink(day, "stress", None)
                    continue
                for name in ("fitness_http_attempts", "component_auth_http_attempts", "body_bytes", "elapsed_ms"):
                    stress[name] += result.metrics[name]
                stress["responses_closed"] += bool(result.metrics["response_closed"])
                if result.status != "available":
                    stress["source_errors"] += 1
                signal_sink(day, "stress", result.payload if result.status == "available" else None)
        if diagnostics is not None:
            diagnostics["stress"] = stress

    return [rows[day] for day in sorted(rows)]
