"""One explicit, previous Oslo-day curve in the scheduled summary window."""

import json
import re
from dataclasses import dataclass
from datetime import date, timedelta
from zoneinfo import ZoneInfo

from botocore.exceptions import ClientError

from .granular import json_bytes, sha256
from .r2_store import missing_object
from .sources.provider_config import ProviderSelection, selection, validate_account

ZONE = "Europe/Oslo"


def require(condition):
    if not condition:
        raise ValueError("Unverified night battery selection.")


@dataclass(frozen=True)
class Plan:
    day: str
    run_id: str
    legacy: ProviderSelection
    personal: ProviderSelection | None

    @property
    def provider(self):
        return "personal" if self.personal else "connect"


def configure(request, env, now, *, scheduled_night, dispatch=False):
    choice = env.get("GARMIN_NIGHT_BATTERY_PROVIDER", "")
    if choice == "":
        return None
    event = "workflow_dispatch" if dispatch else "schedule"
    require(
        scheduled_night
        and request.scheduled
        and request.mode == "general"
        and choice in ("connect", "personal")
        and env.get("REFRESH_EVENT") == env.get("GITHUB_EVENT_NAME") == event
        and (env.get("ACTIONS_CRON_EXPRESSION") or "") == ("" if dispatch else "15 3 * * *")
        and (env.get("REFRESH_SCHEDULED_MODE") or "") == ("night" if dispatch else "")
        and (env.get("REFRESH_SCHEDULE_OWNER") or "") == ("cloudflare" if dispatch else "")
        and not any(
            (
                request.request_id,
                request.wake_date,
                request.activity_id,
                request.expected_date,
                request.include_granular,
                request.repair_only,
                request.backfill,
            )
        )
        and request.new_activity_expected
        and env.get("LATEST_NEW_ACTIVITY_EXPECTED") in (None, "", "true")
        and all(
            env.get(k) in (None, "", "false")
            for k in ("ACTIVITY_ONLY", "NIGHT_ONLY", "INCLUDE_GRANULAR", "LATEST_R2_ONLY")
        )
        and not any(
            env.get(k)
            for k in (
                "HEALTH_START",
                "HEALTH_END",
                "BACKFILL_START_YEAR",
                "BACKFILL_END_YEAR",
                "SYNC_REQUEST_ID",
                "LATEST_WAKE_DATE",
                "LATEST_ACTIVITY_ID",
                "LATEST_EXPECTED_DATE",
            )
        )
        and env.get("HEALTH_TIMEZONE") == ZONE
        and env.get("GARMIN_PROVIDER", "legacy") == "legacy"
        and "GARMIN_MORNING_SOURCES" not in env
        and re.fullmatch("[1-9][0-9]{0,15}", request.run_id)
        and int(request.run_id) <= 9007199254740991
        and env.get("GITHUB_RUN_ID") == request.run_id
        and not any(
            env.get(k)
            for k in ("GARMIN_PROVIDER_FILE", "GARMINTOKENS_FILE", "GARMIN_PERSONAL_API_KEY_FILE")
        )
    )
    validate_account(env.get("GARMIN_ACCOUNT"))
    legacy = selection(env)
    if legacy.managed:
        from .sources.owner_adapter import require_owner

        require_owner(legacy.account)
    else:
        legacy.credential()
    personal = None
    if choice == "personal":
        target = {**env, "GARMIN_PROVIDER": "personal"}
        target.pop("GARMIN_CONNECT_SESSION", None)
        personal = selection(target)
        personal.credential()
    day = now.astimezone(ZoneInfo(ZONE)).date() - timedelta(days=1)
    return Plan(day.isoformat(), request.run_id, legacy, personal)


class NightBattery:
    def __init__(self, plan, signals, window, client, login):
        self.plan = plan
        self.signals = signals
        self.key = f"refresh/checks/v1/night-battery/{plan.run_id}.json"
        require(window["start"] <= date.fromisoformat(plan.day) <= window["end"])
        require(client.provider == "legacy" and client.account_identity == plan.legacy.account)
        self.metrics = {}
        self.prior = self._receipt()
        channel = signals.bind_battery_day(plan.day)
        if self.prior is not None:
            check = json.loads(self.prior)["check"]
            require(self.prior == self._encode(check, channel))
            self._select([])  # Do not collect a replacement even for an empty prior result.
        elif plan.personal:
            personal = login(chosen=plan.personal)
            require(
                personal.provider == "personal"
                and personal.verify_account(night_battery=True) == plan.legacy.account
            )
            self._select(personal.get_body_battery(plan.day, plan.day))
            self.metrics = {
                k: personal.metrics[k]
                for k in (
                    "auth_http_attempts",
                    "identity_http_attempts",
                    "fitness_http_attempts",
                    "body_bytes",
                )
            }

    def _select(self, rows):
        self.signals.select_battery_curve(
            self.plan.day,
            rows,
            provider=self.plan.provider,
            timezone=ZONE,
            connect_identity=self.plan.legacy.account,
            selected_identity=self.plan.legacy.account,
        )

    def connect_reply(self, first, last, rows):
        """Observe the ordinary range response before any of its rows are collected."""
        if self.prior is not None or self.plan.personal or not first <= self.plan.day <= last:
            return
        require(type(rows) is list)
        selected = []
        for row in rows:
            require(type(row) is dict)
            days = [row[k] for k in ("date", "calendarDate", "summaryDate") if k in row]
            require(days and all(d == days[0] for d in days))
            day = days[0]
            require(
                isinstance(day, str)
                and first <= day <= last
                and date.fromisoformat(day).isoformat() == day
            )
            if day == self.plan.day:
                selected.append(row)
        self._select(selected)

    def _receipt(self):
        try:
            return self.signals.store.get_snapshot(self.key, max_bytes=2048).data
        except ClientError as exc:
            if not missing_object(exc):
                raise
            return None

    def _encode(self, check, channel):
        require(type(check) is dict and set(check) == {"status", "ambiguous_instants"})
        require(check["status"] in ("observed", "ambiguous", "absent", "empty"))
        require(
            type(check["ambiguous_instants"]) is int and 0 <= check["ambiguous_instants"] <= 10000
        )
        if check["status"] == "observed":
            require(
                channel
                and channel.get("latest_curve_provider") == self.plan.provider
                and channel.get("status") == "available"
                and channel.get("readings")
            )
        scope = [self.plan.run_id, self.plan.day, self.plan.provider, self.plan.legacy.account]
        return json_bytes(
            {
                "schema_version": 1,
                "check": check,
                "binding": sha256(json_bytes([scope, check, channel])),
            }
        )

    def finish(self, signal_report):
        channel = self.signals.verified_battery_channel()
        reused = self.prior is not None
        check = json.loads(self.prior)["check"] if reused else signal_report["battery_curve_check"]
        body = self._encode(check, channel)
        if reused:
            require(self.prior == body)
            signal_report["battery_curve_check"] = dict(check, reused=True)
        else:
            require(self.signals.store.put_if_absent(self.key, body, "application/json"))
            require(self._receipt() == body)
        partial = (
            check["status"] != "observed"
            or bool(check["ambiguous_instants"])
            or "partial_source" in channel.get("quality_flags", [])
        )
        return dict(
            check,
            day=self.plan.day,
            provider=self.plan.provider,
            reused=reused,
            partial=partial,
            coverage="unknown",
            personal_http=self.metrics,
        )
