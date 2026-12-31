"""Dated Connect ownership at the actual guarded SDK send boundary."""

import json
from contextvars import copy_context

import pytest
from test_connect_session import Owner
from test_history_auth_transport import DAY, PRIVATE, allow_auth, token
from test_history_auth_transport import fixture as fixture
from test_managed_session import system as system

from pipeline.history_source import HistorySource
from pipeline.history_state import Stop
from pipeline.sources.history_owner import bind_history_owner
from pipeline.sources.owner_adapter import bind_owner
from pipeline.sources.provider_config import selection


@pytest.fixture
def managed(fixture):
    original, sends, saved, clock, state = fixture
    owner = Owner()
    owner.image = original.chosen.credential()
    owner.account = original.chosen.account
    chosen = selection(
        {
            "GARMIN_PROVIDER": "legacy",
            "GARMIN_ACCOUNT": owner.account,
            "GARMIN_CONNECT_SESSION": "managed",
        }
    )
    reader = HistorySource(
        original.plan, original.intent, original.folder, chosen=chosen, clock=clock
    )
    allow_auth(state)
    state.auth_value["refresh_token"] = "synthetic-rotated"
    try:
        yield reader, owner, sends, saved, clock, state
    finally:
        reader.close()


@pytest.mark.parametrize("rotate", [True, False])
def test_verified_rotation_and_bounded_reload(managed, rotate):
    reader, owner, sends, saved, clock, state = managed
    if not rotate:
        del state.auth_value["refresh_token"]
    with bind_history_owner(owner):
        assert reader.read("hr")["status"] == "ready"
        assert owner.events == ["begin", "stage", "commit"]
        assert json.loads(owner.image)["di_refresh_token"] == (
            "synthetic-rotated" if rotate else "synthetic-refresh"
        )
        reader.reload()
        assert reader.reload_ack
        reader.wait_archive()
        assert reader.read("hr")["status"] == "ready"
        with pytest.raises(Stop, match="reload_not_admitted"):
            reader.reload()
    assert reader.http_count == len(sends) == 6
    assert [m for m, _, _ in sends] == ["POST", "GET", "GET", "GET", "POST", "GET"]
    assert [round(t - 2000, 1) for t in state.request_times] == [0, 1.5, 3, 4.5, 6, 66]
    assert "synthetic-rotated" not in repr(saved) and "access_token" not in repr(saved)
    assert reader.body_bytes > len(state.responses[0].body)
    assert all(r.closed for r in state.responses)


@pytest.mark.parametrize("scope", ["absent", "hosted", "wrong", "lost", "bad_session"])
def test_no_managed_fallback(managed, scope):
    from contextlib import nullcontext

    reader, owner, sends, *_ = managed
    if scope == "wrong":
        owner.account = "different"
    if scope == "lost":
        owner.valid = False
    if scope == "bad_session":
        owner.image = "{}"
    context = {"absent": nullcontext, "hosted": lambda: bind_owner(owner)}.get(
        scope, lambda: bind_history_owner(owner)
    )
    with context(), pytest.raises(Stop):
        reader.read("hr")
    assert not sends


@pytest.mark.parametrize("fault", ["denied", "lost", "duplicate", "foreign", "identity", "rate"])
def test_ambiguous_auth_or_identity_blocks_further_sends(managed, fault):
    reader, owner, sends, saved, _, state = managed
    if fault == "denied":
        state.auth_status = 401
    if fault == "lost":
        state.auth_error = OSError(PRIVATE)
    if fault == "duplicate":
        state.auth_value = b'{"access_token":"a","access_token":"b"}'
    if fault == "foreign":
        state.auth_value["client_id"] = "foreign"
    if fault == "identity":
        state.profile_status = 403
    if fault == "rate":
        state.auth_status = 429
    with bind_history_owner(owner):
        with pytest.raises(Stop) as first:
            reader.read("hr")
        with pytest.raises(Stop) as second:
            reader.read("hr")
    assert first.value is second.value
    if fault == "rate":
        assert first.value.category == "rate_limited" and first.value.not_before
    assert not owner.valid and "commit" not in owner.events
    assert len(sends) == reader.http_count == (2 if fault == "identity" else 1)
    assert PRIVATE not in repr(saved)


def test_date_claim_and_next_consumer_share_verified_session(system, managed):
    reader, owner, sends, _, _, _ = managed
    params = {**system.params, "account": owner.account}
    system.api.provision(**params, raw=owner.image)

    def archive():
        assert reader.read("hr")["status"] == "ready"
        return 0

    def hosted():
        from pipeline.sources.owner_adapter import _active

        current = json.loads(_active.get().owner.current())
        assert current["di_refresh_token"] == "synthetic-rotated"
        return 0

    run = dict(**params, binding="a" * 64, entry=archive)
    assert system.api.execute_history(**run) == ("renewed", 0)
    assert system.api.execute_history(**run)[0] == "prior"
    assert system.api.execute(**params, run=1, job="refresh", entry=hosted) == ("unchanged", 0)
    assert reader.http_count == len(sends) == 4


@pytest.mark.parametrize("reason", ["cancel", "deadline", "ownership"])
def test_renewal_reservation_may_consume_last_margin(managed, monkeypatch, reason):
    reader, owner, sends, _, clock, _ = managed
    begin = owner.begin

    def delayed_begin():
        begin()
        if reason == "cancel":
            monkeypatch.setattr(type(reader.folder), "exists", lambda p: p.name == "CANCEL")
        elif reason == "deadline":
            clock.sleep(reader.intent["max_seconds"] - 30)
        else:
            owner.valid = False

    owner.begin = delayed_begin
    with bind_history_owner(owner), pytest.raises(Stop) as err:
        reader.read("hr")
    if reason != "ownership":
        assert err.value.category == (
            "date_deadline" if reason == "deadline" else "cancelled_or_deadline"
        )
    assert owner.events == ["begin", "stop"]
    assert reader.http_count == len(sends) == 0


@pytest.mark.parametrize("fault", ["copy", "replacement", "sleep", "expired", "image"])
def test_stale_client_blocked_before_reload(managed, fault):
    reader, owner, sends, _, clock, state = managed
    owner.image = json.dumps({**json.loads(owner.image), "di_token": token(5000)})
    with bind_history_owner(owner):
        assert reader.read("hr")["status"] == "ready"
        assert not owner.events
        context = copy_context()
        if fault == "sleep":
            sleep = clock.sleep

            def revoke(seconds):
                sleep(seconds)
                owner.valid = False

            clock.sleep = revoke
        elif fault == "expired":
            state.wall_now = 6000
        elif fault == "image":
            owner.image = json.dumps({**json.loads(owner.image), "di_token": token(5001)})
        if fault not in ("copy", "replacement"):
            with pytest.raises(Stop):
                reader.reload()
    if fault == "copy":
        with pytest.raises(Stop):
            context.run(reader.reload)
    if fault == "replacement":
        other = Owner()
        other.account, other.image = owner.account, owner.image
        with bind_history_owner(other), pytest.raises(Stop):
            reader.reload()
        assert not other.events
    assert reader.http_count == len(sends) == 3
    assert "begin" not in owner.events and not reader.reload_ack


@pytest.mark.parametrize("fault", ["duplicate", "wrong", "wrong_id", "lost_at_commit"])
def test_no_acceptance_without_unambiguous_profile_and_readback(managed, monkeypatch, fault):
    import requests
    from test_history_auth_transport import response

    reader, owner, sends, *_ = managed
    send = requests.adapters.HTTPAdapter.send

    def profile(*args, **kwargs):
        result = send(*args, **kwargs)
        if fault == "duplicate":
            return response(200, b'{"displayName":"other","displayName":"synthetic","profileId":7}')
        if fault == "wrong":
            return response(200, {"displayName": "other", "profileId": 7})
        if fault == "wrong_id":
            return response(200, {"displayName": "synthetic", "profileId": True})
        return result

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", profile)
    if fault == "lost_at_commit":
        owner.commit = lambda: None  # The owner did not actually retain the candidate.
    with bind_history_owner(owner), pytest.raises(Stop):
        reader.read("hr")
    assert owner.events == ["begin", "stage", "stop"]
    assert reader.http_count == len(sends) == 2


@pytest.mark.parametrize("failure", ["bytes", "max_http", "rate", "denial", "profile"])
def test_product_failure_is_separate_from_renewal(managed, failure):
    reader, owner, sends, _, _, state = managed
    if failure == "bytes":
        state.fitness_values = [b" " * (5 * 1024 * 1024)]
    if failure == "max_http":
        reader.intent["max_http"] = 3
    if failure == "rate":
        state.fitness_status = 429
    if failure == "denial":
        state.fitness_status = 401
    if failure == "profile":
        state.fitness_values = [{"userProfilePK": 8, "calendarDate": DAY}]
    with bind_history_owner(owner):
        with pytest.raises(Stop) as err:
            reader.read("hr")
        with pytest.raises(Stop):
            reader.read("hr")
    if failure == "rate":
        assert err.value.category == "rate_limited" and err.value.not_before
    if failure == "bytes":
        assert err.value.category == "body_bound"
    assert owner.valid is (failure not in ("denial", "profile"))
    assert reader.http_count == len(sends) == (3 if failure == "max_http" else 4)


def test_unreviewed_sdk_rejected_before_use(managed, monkeypatch):
    from pipeline import history_source

    reader, owner, sends, *_ = managed
    monkeypatch.setattr(history_source, "version", lambda name: "0.3.20")
    with bind_history_owner(owner), pytest.raises(Stop, match="sdk_version"):
        reader.read("hr")
    assert not sends and not owner.events


def measurement(stream):
    row = {"userProfilePK": 7, "calendarDate": DAY}
    if stream == "hr":
        row["heartRateValues"] = [[1777550400000, 60]]
    else:
        row["hrvSummary"] = {"calendarDate": DAY, "lastNightAvg": 45}
        row["hrvReadings"] = [
            {
                "hrvValue": 30,
                "readingTimeGMT": DAY + "T01:00:00",
                "readingTimeLocal": DAY + "T03:00:00",
            }
        ]
    return row


@pytest.mark.parametrize("stream", ["hr", "hrv"])
@pytest.mark.parametrize("key", ["userProfilePK", r"userProfile\u0050K"])
def test_duplicate_identity_before_sdk_or_reload(managed, stream, key):
    reader, owner, sends, saved, _, state = managed
    reader.intent["streams"] = [stream]
    wire = ('{"' + key + '":8,' + json.dumps(measurement(stream))[1:]).encode()
    state.fitness_values = [wire]
    with bind_history_owner(owner):
        with pytest.raises(Stop):
            reader.read(stream)
        with pytest.raises(Stop):
            reader.reload()
    assert owner.events == ["begin", "stage", "commit", "stop"]
    assert reader.http_count == len(sends) == 4
    assert saved[f"/source/date/{stream}-04.wire"] == wire
    assert not any(k.endswith(".view.json") for k in saved)


def test_two_empty_channels_one_reload_full_meter(managed):
    reader, owner, sends, _, clock, state = managed
    streams = reader.intent["streams"] = ["hr", "hrv"]
    state.fitness_values = [(204, None), (204, None), measurement("hr"), measurement("hrv")]
    with bind_history_owner(owner):
        for stream in streams:
            assert reader.read(stream)["status"] == "empty_unresolved"
        reader.reload()
        reader.wait_archive()
        for stream in streams:
            assert reader.read(stream)["status"] == "ready"
    assert reader.http_count == len(sends) == 8
    assert reader.calendar_counts["UTC"][DAY] == {"HTTP": 8, "reload_intent": 1, "reload_ACK": 1}
    assert state.request_times[6] - state.request_times[5] == 60
    assert owner.events == ["begin", "stage", "commit"]
