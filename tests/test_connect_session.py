"""Connect's private owner is opt-in. All accounts and sessions here are synthetic."""

import json
from contextvars import copy_context
from datetime import datetime, timezone
from types import SimpleNamespace
from urllib.parse import urlsplit

import garminconnect
import pytest
import requests
from garminconnect.api import base
from garminconnect.client import tokens

from pipeline import local_bootstrap, night_battery, provider_check, provider_setup
from pipeline.morning_source_plan import configured_morning_plan
from pipeline.refresh import RefreshRequest
from pipeline.sources.garmin import _history_login, _login
from pipeline.sources.garmin_personal import PersonalGarmin
from pipeline.sources.garmin_policy import GarminReadOnlyViolation
from pipeline.sources.garmin_readonly import ReadOnlyGarmin
from pipeline.sources.owner_adapter import Held, bind_owner
from pipeline.sources.provider_config import selection
from scripts.benchmark_summary_windows import SummaryGarmin

ACCOUNT = "sample-reader"
ENV = {"GARMIN_PROVIDER": "legacy", "GARMIN_ACCOUNT": ACCOUNT, "GARMIN_CONNECT_SESSION": "managed"}


@pytest.mark.parametrize(
    "key,value",
    [
        ("GARMINTOKENS", "dummy"),
        ("GARMINTOKENS_FILE", "not-a-real-file"),
        ("GARMINTOKENS", ""),
        ("GARMINTOKENS_FILE", ""),
        ("GARMIN_CONNECT_SESSION", "auto"),
        ("GARMIN_CONNECT_SESSION", ""),
        ("GARMIN_PROVIDER", "personal"),
        ("GARMIN_ACCOUNT", ""),
    ],
)
def test_invalid_configuration_rejected_before_access(key, value):
    with pytest.raises(ValueError):
        selection({**ENV, key: value})


def test_managed_selection_is_not_a_credential():
    selected = selection(ENV)
    assert selected.provider == "legacy" and selected.managed
    with pytest.raises(ValueError):
        selected.credential()
    with pytest.raises(RuntimeError):
        _login(chosen=selected)


DAY = "2024-02-01"


def session(n, refresh=None):
    return json.dumps(
        {
            "di_token": f"sample-access-{n}",
            "di_refresh_token": f"sample-refresh-{n if refresh is None else refresh}",
            "di_client_id": "sample-client",
        }
    )


class Owner:
    account = ACCOUNT
    valid = True
    pending = None

    def __init__(self):
        self.image = session(0)
        self.events = []

    def check(self):
        return self.valid

    def current(self):
        return self.image

    def begin(self):
        assert self.pending is None
        self.pending = "begun"
        self.events.append("begin")

    def stage(self, value):
        assert self.pending == "begun"
        self.pending = value
        self.events.append("stage")

    def commit(self):
        assert self.pending not in (None, "begun")
        self.image, self.pending = self.pending, None
        self.events.append("commit")

    def stop(self):
        self.valid = False
        self.events.append("stop")


def reply(data, status=200):
    result = requests.Response()
    result.status_code = status
    result._content = json.dumps(data).encode()
    return result


@pytest.fixture
def model(monkeypatch):
    owner = Owner()
    original = garminconnect.Garmin
    peer = SimpleNamespace(expired={"sample-access-0"}, version=0, fault=None, clients=0)
    paths = {
        "/userprofile-service/socialProfile": "profile",
        "/userprofile-service/userprofile/user-settings": "settings",
        "/activitylist-service/activities/search/activities": "page",
    }

    def post(url, **kw):
        assert url == "https://diauth.garmin.com/di-oauth2-service/oauth/token"
        assert kw["allow_redirects"] is False
        assert kw["data"]["refresh_token"] == f"sample-refresh-{peer.version}"
        owner.events.append("post")
        if peer.fault == "denied":
            return reply({}, 400)
        peer.version += 1
        if peer.fault == "lost":
            raise requests.Timeout("private-failure-detail")
        body = {"access_token": f"sample-access-{peer.version}"}
        if peer.fault != "reuse":
            body["refresh_token"] = f"sample-refresh-{peer.version}"
        response = reply(body)
        if peer.fault == "ambiguous":
            response._content = b'{"access_token":null,' + response.content[1:]
        return response

    def get(method, url, **kw):
        assert method == "GET" and kw["allow_redirects"] is False
        assert kw["headers"]["Authorization"] == f"Bearer sample-access-{peer.version}"
        if kw.get("stream"):
            owner.events.append("stream")
            if peer.fault == "timeout":
                raise requests.Timeout("private-failure-detail")
            if peer.fault == "lost_owner":
                owner.valid = False
            return peer.response
        kind = paths[urlsplit(url).path]
        owner.events.append(kind)
        if kind == "page" and peer.fault == "rejected":
            return reply({}, 401)
        if kind == "profile":
            response = reply({"displayName": "other" if peer.fault == "wrong" else ACCOUNT})
            if peer.fault == "duplicate":
                response._content = b'{"displayName":"other",' + response.content[1:]
            return response
        return reply({"userData": {}} if kind == "settings" else [])

    def forbidden(*a, **kw):
        pytest.fail("Unexpected disk or login path")

    def sdk():
        peer.clients += 1
        real = original()
        client = real.client
        client.cs.request = client.load = client.dump = client.login = forbidden
        client._http_post = post
        client._api_session.request = get
        return real

    monkeypatch.setattr(garminconnect, "Garmin", sdk)
    monkeypatch.setattr(
        tokens, "_decode_jwt_payload", lambda t: {"exp": 1 if t in peer.expired else 4102444800}
    )
    monkeypatch.setattr(base, "time", SimpleNamespace(sleep=lambda _: None))
    return owner, peer


def test_each_job_uses_last_confirmed_session(model):
    owner, peer = model
    for n in (1, 2):
        with bind_owner(owner):
            reader = _login(env=ENV)
            assert isinstance(reader, ReadOnlyGarmin)
            assert reader.account_identity == ACCOUNT
            assert _login(chosen=selection(ENV)) is reader
            assert reader.get_activity_page(DAY, DAY) == []
            assert owner.image == session(n) and peer.clients == n
            assert (
                owner.events
                == ["begin", "post", "stage", "profile", "commit", "settings", "page"] * n
            )
            peer.expired.add(f"sample-access-{n}")


def test_renewal_inside_read_verifies_before_data(model):
    owner, peer = model
    peer.expired.clear()
    with bind_owner(owner):
        reader = _login(env=ENV)
        peer.expired.add("sample-access-0")
        assert reader.get_activity_page(DAY, DAY) == []
        assert owner.image == session(1)
        assert owner.events == [
            "profile",
            "settings",
            "begin",
            "post",
            "stage",
            "profile",
            "commit",
            "page",
        ]


def test_refresh_value_retained_when_omitted(model):
    owner, peer = model
    peer.fault = "reuse"
    with bind_owner(owner):
        _login(env=ENV)
        assert owner.image == session(1, 0)


@pytest.mark.parametrize("fault", ["lost", "denied", "ambiguous", "wrong", "duplicate"])
def test_failed_renewal_or_identity_never_retries(model, fault):
    owner, peer = model
    peer.fault = fault
    with bind_owner(owner):
        with pytest.raises(Held) as err:
            _login(env=ENV)
        assert err.value.__context__ is None and ACCOUNT not in str(err.value)
        assert owner.image == session(0)
        events = ["begin", "post"]
        if fault in ("wrong", "duplicate"):
            events.extend(["stage", "profile"])
        with pytest.raises(Held):
            _login(env=ENV)
        assert owner.events == events + ["stop"]


def test_no_call_after_close_or_in_copied_context(model):
    owner, peer = model
    with bind_owner(owner):
        reader = _login(env=ENV)
        context = copy_context()
        with pytest.raises(GarminReadOnlyViolation):
            reader.connectapi("/unapproved")
        with pytest.raises(Held), bind_owner(Owner()):
            pytest.fail("nested owner")
    before = owner.events.copy()
    with pytest.raises(Held):
        context.run(reader.get_activity_page, DAY, DAY)
    with bind_owner(owner):
        with pytest.raises(Held):
            reader.get_activity_page(DAY, DAY)
    assert owner.events == before and peer.clients == 1


@pytest.mark.parametrize("fault", ["lease", "stale", "rejected"])
def test_no_retry_after_owner_or_data_failure(model, fault):
    owner, peer = model
    with bind_owner(owner):
        reader = _login(env=ENV)
        if fault == "lease":
            owner.valid = False
        elif fault == "stale":
            owner.image = session(0)
        else:
            peer.fault = "rejected"
        for _ in range(2):
            with pytest.raises(Held):
                reader.get_activity_page(DAY, DAY)
        assert owner.events.count("page") == int(fault == "rejected")
        assert owner.events.count("stop") == 1


def test_binding_required_before_sdk(model):
    owner, peer = model
    with pytest.raises(Held):
        _login(env={**ENV, "GARMIN_OWNER": "untrusted.module"})
    with bind_owner(owner), pytest.raises(Held):
        _login(env={**ENV, "GARMIN_ACCOUNT": ACCOUNT.upper()})
    assert peer.clients == 0 and owner.events == ["stop"]


def test_separate_tools_cannot_borrow_binding(model, monkeypatch):
    owner, peer = model
    for key, value in ENV.items():
        monkeypatch.setenv(key, value)
    for key in ("GARMINTOKENS", "GARMINTOKENS_FILE", "GARMIN_PROVIDER_FILE"):
        monkeypatch.delenv(key, raising=False)
    with bind_owner(owner):
        for action in (
            lambda: provider_check.run(env=ENV),
            lambda: provider_setup.prepare_switch("legacy", ENV),
            lambda: _history_login(selection(ENV), None, None),
            local_bootstrap.LazyGarmin,
        ):
            with pytest.raises(ValueError):
                action()
    assert peer.clients == 0 and not owner.events


@pytest.mark.parametrize("night", [False, True])
def test_secondary_personal_keeps_its_own_credential(model, night):
    owner, peer = model
    env = {**ENV, "GARMIN_PERSONAL_API_KEY": "personal-example"}

    def plan():
        if night:
            choice = night_battery.configure(
                RefreshRequest(scheduled=True, run_id="123"),
                {
                    **env,
                    "GARMIN_NIGHT_BATTERY_PROVIDER": "personal",
                    "REFRESH_EVENT": "schedule",
                    "GITHUB_EVENT_NAME": "schedule",
                    "ACTIONS_CRON_EXPRESSION": "15 3 * * *",
                    "HEALTH_TIMEZONE": "Europe/Oslo",
                    "GITHUB_RUN_ID": "123",
                },
                datetime(2024, 2, 2, tzinfo=timezone.utc),
                scheduled_night=True,
            )
            return choice.legacy, choice.personal
        return configured_morning_plan(
            {**env, "GARMIN_MORNING_SOURCES": '{"hrv_readings":"personal"}'}
        )._selections

    with pytest.raises(Held):
        plan()
    with bind_owner(owner):
        legacy, personal = plan()
        assert (
            legacy.managed
            and not personal.managed
            and personal.account == legacy.account == ACCOUNT
        )
        assert isinstance(_login(chosen=personal), PersonalGarmin)
        assert personal.credential() == "personal-example"
        del env["GARMIN_PERSONAL_API_KEY"]
        with pytest.raises(ValueError):
            plan()
    assert not owner.events and peer.clients == 0


@pytest.mark.parametrize("stress", [False, True])
@pytest.mark.parametrize(
    "fault", [401, 429, 302, "timeout", "lost_owner", "read_timeout", "expired", 200]
)
def test_managed_stream_status_close_and_no_replay(model, stress, fault):
    from test_night_stress_collection import StressResponse

    owner, peer = model
    peer.fault = fault
    peer.response = StressResponse(b"[]", status=fault if type(fault) is int else 200)
    if fault == "read_timeout":

        def timeout(*args, **kwargs):
            raise requests.Timeout("stream timeout")

        peer.response.read1 = timeout
    with bind_owner(owner):
        reader = _login(env=ENV)
        read = reader.get_stress_data if stress else reader.get_training_readiness_bounded
        owner.events.clear()
        if fault == "expired":
            owner.valid = False
        if fault == 302:
            with pytest.raises(GarminReadOnlyViolation):
                read(DAY)
        else:
            result = read(DAY)
            expected = {401: "auth_required", 200: "available"}.get(fault, "source_error")
            assert result.status == expected
            assert result.metrics["fitness_http_attempts"] == int(fault != "expired")
            assert result.metrics["component_auth_http_attempts"] == 0
            assert result.metrics["response_closed"] == peer.response.closed
        assert peer.response.closed == (fault not in ("timeout", "expired"))
        assert peer.response.count == (2 if fault == 200 else 0)
        if fault == 200:
            assert owner.events == ["stream"]
            return
        blocked = read(DAY)
        assert blocked.status == "source_error" and blocked.metrics["fitness_http_attempts"] == 0
        assert not blocked.metrics["response_closed"]
        assert owner.events == (["stop"] if fault == "expired" else ["stream", "stop"])


@pytest.mark.parametrize("fault", [401, 429, "timeout"])
def test_managed_stream_training_consumer(model, fault):
    from test_night_stress_collection import StressResponse
    from test_training_day import CONFIG, NOW, MemoryClient

    from pipeline import training_sync
    from pipeline.r2_store import R2Store

    owner, peer = model
    peer.fault = fault
    peer.response = StressResponse(b"[]", status=fault)
    with bind_owner(owner):
        reader = _login(env=ENV)
        result = training_sync.run(
            store=R2Store(client=MemoryClient(), bucket="synthetic"),
            garmin=reader,
            config=CONFIG,
            now=NOW,
        )
        assert result["status"] == ("auth_required" if fault == 401 else "source_error")
        assert result["fitness_http_attempts"] == 1
        assert result["component_auth_http_attempts"] == 0
        assert owner.events[-2:] == ["stream", "stop"]


@pytest.mark.parametrize("fault", [401, 429, "timeout"])
def test_managed_stream_stress_counts_one_send_across_two_days(model, fault):
    from test_night_stress_collection import StressResponse

    from pipeline.sources import garmin_health

    owner, peer = model
    peer.fault = fault
    peer.response = StressResponse(b"[]", status=fault)
    with bind_owner(owner):
        client = SummaryGarmin()
        client.get_stress_data = _login(env=ENV).get_stress_data
        diagnostics = {}
        garmin_health.fetch(
            datetime(2024, 2, 1).date(),
            datetime(2024, 2, 2).date(),
            client=client,
            request_pause=0,
            diagnostics=diagnostics,
            signal_sink=lambda *a: None,
            collect_stress=True,
        )
        stress = diagnostics["stress"]
        assert stress["source_attempts"] == stress["source_errors"] == 2
        assert stress["fitness_http_attempts"] == 1
        assert stress["component_auth_http_attempts"] == 0
        assert stress["responses_closed"] == int(fault != "timeout")
        assert owner.events[-2:] == ["stream", "stop"]
