"""Explicit, invocation-local morning routes. No implicit connection fallback."""
from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field

from .sources.provider_capabilities import capabilities
from .sources.provider_config import ProviderSelection, selection, validate_account

PRODUCT_METHODS = {
    "sleep_stages": "get_sleep_data",
    "hrv_readings": "get_hrv_data",
    "heart_rate_readings": "get_heart_rates",
}
# One current morning: two night products and at most seven source calendars
# admitted by collect_heart_rate. This is a logical-call bound, not an HTTP quota.
MAX_FITNESS_CALLS = 9


@dataclass(frozen=True)
class Route:
    product: str
    provider: str
    supported: bool


@dataclass(frozen=True)
class MorningSourcePlan:
    routes: tuple[Route, ...]
    _selections: tuple[ProviderSelection, ...] = field(repr=False)


def morning_plan(default: ProviderSelection, overrides: dict[str, str], *,
                 alternate: ProviderSelection | None = None) -> MorningSourcePlan:
    """Freeze choices without loading credentials; all opt-in accounts are bound."""
    if not isinstance(overrides, dict) or set(overrides).difference(PRODUCT_METHODS):
        raise ValueError("Unsupported morning product.")
    choices = (default,) if alternate is None else (default, alternate)
    for choice in choices:
        if not isinstance(choice, ProviderSelection):
            raise ValueError("Expected an installation selection.")
        capabilities(choice.provider)
        validate_account(choice.account)
    if alternate is not None and (alternate.provider == default.provider or alternate.account != default.account):
        raise ValueError("A second connection requires matching account settings.")
    selected = {choice.provider: choice for choice in choices}
    routes = []
    for product in PRODUCT_METHODS:
        provider = overrides.get(product, default.provider)
        if not isinstance(provider, str) or provider not in selected:
            raise ValueError("Selected morning connection is unavailable.")
        supported = capabilities(provider)[product]
        if product in overrides and not supported:
            raise ValueError("Selected provider does not support this product.")
        routes.append(Route(product, provider, supported))
    return MorningSourcePlan(tuple(routes), choices)


def configured_morning_plan(env: Mapping[str, str]) -> MorningSourcePlan | None:
    """Resolve one explicit product map against the installation's account and default."""
    if "GARMIN_MORNING_SOURCES" not in env:
        return None

    def unique(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("Duplicate morning product.")
        return result

    try:
        raw = env["GARMIN_MORNING_SOURCES"]
        if type(raw) is not str or len(raw) > 4096:
            raise ValueError
        overrides = json.loads(raw, object_pairs_hook=unique)
        if (type(overrides) is not dict or not overrides or not overrides.keys() <= PRODUCT_METHODS.keys()
                or any(value not in ("legacy", "personal") for value in overrides.values())):
            raise ValueError
    except (ValueError, RecursionError):
        raise ValueError("Invalid GARMIN_MORNING_SOURCES product map.") from None

    default = selection(env)
    validate_account(default.account)
    alternate = None
    if any(provider != default.provider for provider in overrides.values()):
        # The installation metadata identifies the default, never a second account.
        other = "personal" if default.provider == "legacy" else "legacy"
        target = dict(env)
        target.pop("GARMIN_PROVIDER_FILE", None)
        target.pop("GARMIN_CONNECT_SESSION", None)
        target.update(GARMIN_PROVIDER=other, GARMIN_ACCOUNT=default.account)
        alternate = selection(target)
    plan = morning_plan(default, overrides, alternate=alternate)
    selected = {route.provider for route in plan.routes if route.supported}
    for choice in plan._selections:
        if choice.provider in selected:
            if choice.managed:
                from .sources.owner_adapter import require_owner

                require_owner(choice.account)
                continue
            name = choice.credential_name
            value, path = env.get(name), env.get(name + "_FILE")
            if (bool(value) == bool(path) or type(value or path) is not str
                    or not (value or path).strip()):
                raise ValueError("Choose one credential source per selected morning connection.")
    return plan


class MorningSourceError(RuntimeError):
    def __init__(self, status):
        super().__init__("Selected morning connection unavailable")
        self.status = status


def _validate_response(product, day, raw):
    """Qualify each response before another product or calendar can be read."""
    from .health_sync import HealthNotReady, normalize_day

    if product == "heart_rate_readings":
        from .signal_series import _channel, _pending_daily_heart_rate

        if (not _pending_daily_heart_rate(day, raw)
                and _channel(day, "heart_rate", raw)["status"] == "invalid_response"):
            raise MorningSourceError("invalid_response")
    else:
        try:
            normalize_day("sleep" if product == "sleep_stages" else "hrv", day, raw)
        except HealthNotReady as error:
            if error.status != "garmin_not_ready":
                raise MorningSourceError(error.status) from None


def _category(error):
    from .sources.garmin_personal import PersonalSourceError

    if isinstance(error, PersonalSourceError):
        return error.status if error.status in {
            "auth_required", "account_mismatch", "rate_limited", "budget_exhausted",
            "schema_unverified", "request_rejected", "redirect_rejected", "wrong_date",
        } else "source_error"
    response = getattr(error, "response", None)
    status = getattr(response, "status_code", None)
    if type(status) is not int:
        return "source_error"
    return {401: "auth_required", 403: "access_denied", 429: "rate_limited",
            500: "service_error", 502: "service_error", 503: "service_error",
            504: "service_error"}.get(status, "source_error")


class MorningSources:
    """One shared logical budget and one verified client per selected provider."""

    def __init__(self, plan, login):
        if not isinstance(plan, MorningSourcePlan):
            raise ValueError("Expected a frozen morning source plan.")
        # Revalidate even directly constructed dataclasses before any login.
        choices = plan._selections
        if not choices or len(choices) > 2:
            raise ValueError("Invalid morning connections.")
        validated = morning_plan(choices[0], {r.product: r.provider for r in plan.routes
                                            if r.provider != choices[0].provider},
                                 alternate=choices[1] if len(choices) == 2 else None)
        if validated != plan or not callable(login):
            raise ValueError("Invalid morning source plan.")
        self.plan, self._login = plan, login
        self._choices = {choice.provider: choice for choice in choices}
        self._routes = {route.product: route for route in plan.routes}
        self._clients = {}
        self._failures = {}
        self.fitness_calls = self.login_attempts = self.heart_rate_calls = 0

    def supported(self, product):
        return self._routes[product].supported

    def same_provider(self, first, second):
        return self._routes[first].provider == self._routes[second].provider

    def _client(self, provider):
        if provider not in self._clients:
            choice = self._choices[provider]
            self.login_attempts += 1
            client = self._login(chosen=choice)
            if client.provider != provider:
                raise MorningSourceError("source_mismatch")
            account = client.verify_account() if provider == "personal" else client.account_identity
            if account != choice.account:
                raise MorningSourceError("account_mismatch")
            self._clients[provider] = client
        return self._clients[provider]

    def read(self, product, day):
        from .sources.garmin_personal import calendar_day

        calendar_day(day)
        route = self._routes[product]
        if not route.supported:
            raise MorningSourceError("unsupported")
        provider = route.provider
        if provider in self._failures:
            raise MorningSourceError(self._failures[provider])
        if self.fitness_calls >= MAX_FITNESS_CALLS:
            self._failures[provider] = "budget_exhausted"
            raise MorningSourceError("budget_exhausted")
        try:
            client = self._client(provider)
            self.fitness_calls += 1
            self.heart_rate_calls += int(product == "heart_rate_readings")
            raw = getattr(client, PRODUCT_METHODS[product])(day)
            _validate_response(product, day, raw)
            return raw
        except Exception as error:
            category = error.status if isinstance(error, MorningSourceError) else _category(error)
            self._failures[provider] = category
            raise MorningSourceError(category) from None

    def get_sleep_data(self, day):
        return self.read("sleep_stages", day)

    def get_hrv_data(self, day):
        return self.read("hrv_readings", day)

    def get_heart_rates(self, day):
        return self.read("heart_rate_readings", day)

    def report(self):
        return {"routes": [{"product": route.product, "provider": route.provider,
                            "supported": route.supported} for route in self.plan.routes],
                "failures": dict(self._failures), "login_attempts": self.login_attempts,
                "heart_rate_calls": self.heart_rate_calls,
                "fitness_calls": self.fitness_calls, "fitness_call_limit": MAX_FITNESS_CALLS}
