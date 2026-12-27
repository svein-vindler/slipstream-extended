"""Synthetic SDK and conditional object storage only."""

import io
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError
from cryptography.fernet import Fernet
from test_connect_session import ACCOUNT, ENV, session
from test_connect_session import model as model

from pipeline.r2_store import R2BudgetError, R2Store
from pipeline.sources.garmin import _login

PREFIX = "private-session/v1/42/"
HEAD = PREFIX + "head"
SEED = PREFIX + "provision"
FIRST = PREFIX + "claim/00001"


class Bucket:
    def __init__(self):
        self.data = {}
        self.calls = []
        self.fault = None

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        return self

    def paginate(self, **kwargs):
        self.calls.append(("list", ""))
        yield {"Contents": [{"Key": k, "Size": len(v[0])} for k, v in self.data.items()]}

    def get_object(self, *, Bucket, Key):
        self.calls.append(("get", Key))
        if Key not in self.data:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        body, tag, media = self.data[Key]
        return {
            "Body": io.BytesIO(body),
            "ContentLength": len(body),
            "ETag": tag,
            "ContentType": media,
        }

    def put_object(self, *, Bucket, Key, Body, ContentType, IfNoneMatch=None, IfMatch=None):
        self.calls.append(("put", Key))
        if (IfNoneMatch == "*" and Key in self.data) or (IfMatch and self.data[Key][1] != IfMatch):
            raise ClientError({"Error": {"Code": "412"}}, "PutObject")
        tag = f'"revision-{len(self.calls)}"'
        self.data[Key] = (Body, tag, ContentType)
        if self.fault == Key:
            raise TimeoutError("synthetic-storage-detail")
        return {"ETag": tag}


@pytest.fixture
def system(monkeypatch):
    from pipeline import connect_session as api

    bucket = Bucket()
    limits = {}

    def factory():
        return R2Store(client=bucket, bucket="synthetic", **limits)

    monkeypatch.setattr(api, "R2Store", factory)
    params = dict(account=ACCOUNT, key=Fernet.generate_key(), repo=42)
    return SimpleNamespace(api=api, bucket=bucket, limits=limits, store=factory, params=params)


def test_provision_once_and_confirm_read_only(system):
    s = system
    args = dict(**s.params, raw=session(0))
    assert s.api.provision(**args) is None
    assert set(s.bucket.data) == {HEAD, SEED}
    before = s.bucket.data.copy()
    for body, _, _ in before.values():
        assert ACCOUNT.encode() not in body and b"sample-refresh" not in body
    s.bucket.calls.clear()
    assert s.api.confirm(**args) is None
    with pytest.raises(s.api.Held):
        s.api.confirm(**{**args, "raw": session(1)})
    assert all(op == "get" for op, _ in s.bucket.calls)
    with pytest.raises(s.api.Held):
        s.api.provision(**args)
    assert s.bucket.data == before


@pytest.fixture
def ready(system):
    system.api.provision(**system.params, raw=session(0))
    system.bucket.calls.clear()

    def run(entry, number=1, **kwargs):
        return system.api.execute(
            **{**system.params, "job": "refresh", "run": number, **kwargs}, entry=entry
        )

    system.run = run
    return system


def test_two_jobs_use_confirmed_successor_and_replay_never_enters(ready, model):
    _, peer = model

    def product():
        assert _login(env=ENV).account_identity == ACCOUNT
        return 7

    assert ready.run(product) == ("renewed", 7)
    assert ready.run(lambda: pytest.fail("repeat")) == ("prior", None)
    peer.expired.add("sample-access-1")
    assert ready.run(product, 2) == ("renewed", 7)
    assert peer.version == peer.clients == 2
    with pytest.raises(ready.api.Held):
        ready.api.confirm(**ready.params, raw=session(0))


@pytest.mark.parametrize("route", ["new", "stage", "replace", "timeout"])
def test_all_product_writes_share_reserve_after_renewal(ready, model, route):
    s = ready
    s.limits.update(max_writes_per_run=6)

    def product():
        _login(env=ENV)
        first = s.store()
        assert first.remaining_write_attempts == 1
        assert first.can_write_group(attempts=1, byte_count=1)
        assert not first.can_write_group(attempts=2, byte_count=2)
        if route == "timeout":
            s.bucket.fault = "product"
            with pytest.raises(TimeoutError):
                first.put("product", b"x", "application/json")
        elif route == "replace":
            s.bucket.data["product"] = (b"old", '"old"', "application/json")
            assert first.put_if_revision(
                "product", b"x", "application/json", revision='"old"'
            ).accepted
        else:
            first.put("product", b"x", "application/json")
        second = first.new_stage() if route == "stage" else s.store()
        assert not second.can_write_group(attempts=1, byte_count=1)
        assert second.remaining_write_attempts == 0
        with pytest.raises(R2BudgetError):
            second.put("extra", b"x", "application/json")
        return 2

    assert s.run(product) == ("renewed", 2)
    assert sum(op == "put" for op, _ in s.bucket.calls) == 6
    assert sum(op == "list" for op, _ in s.bucket.calls) == 1
    assert s.run(lambda: 0, 2) == ("unused", 0)


@pytest.mark.parametrize(
    "name,reason",
    [
        ("max_writes_per_run", "write_attempt_limit"),
        ("max_bucket_objects", "bucket_object_limit"),
        ("max_write_bytes_per_run", "write_byte_limit"),
        ("max_bucket_bytes", "bucket_byte_limit"),
    ],
)
def test_exact_product_boundary_preserves_close_and_deferral_reason(ready, name, reason):
    s = ready
    count = name in ("max_writes_per_run", "max_bucket_objects")
    limit = 5 if count else 5 * s.api.LIMIT
    before = sum(len(row[0]) for row in s.bucket.data.values())
    initial = (len(s.bucket.data) if count else before) if name.startswith("max_bucket") else 0
    s.limits[name] = initial + limit
    measured = []

    def product():
        store = s.store()
        room = 1 if count else limit - s.api.LIMIT - len(s.bucket.data[FIRST][0])
        assert store.can_write_group(attempts=3, byte_count=room)
        if not count:
            assert not store.can_write_group(attempts=1, byte_count=room + 1)
        for i in range(3 if count else 1):
            store.put(f"row/{i}", b"x" * room, "application/json")
        latest = store.new_stage()
        assert not latest.can_write_group(attempts=1, byte_count=1)
        with pytest.raises(R2BudgetError) as exc:
            latest.put("overflow", b"x", "application/json")
        measured.append(exc.value.reason)
        return 0

    assert s.run(product) == ("unused", 0)
    assert measured == [reason]
    assert "overflow" not in s.bucket.data


@pytest.mark.parametrize("missing", [HEAD, SEED, "both"])
def test_missing_head_or_marker_does_not_reprovision_or_reenter(ready, missing):
    s = ready
    assert s.run(lambda: 0) == ("unused", 0)
    for key in (SEED, HEAD) if missing == "both" else (missing,):
        del s.bucket.data[key]
    s.bucket.calls.clear()
    for check in (s.api.provision, s.api.confirm):
        with pytest.raises(s.api.Held):
            check(**s.params, raw=session(0))
    with pytest.raises(s.api.Held):
        s.run(lambda: pytest.fail("missing predecessor"), 2)
    assert all(op == "get" for op, _ in s.bucket.calls)


@pytest.mark.parametrize("key", [HEAD, SEED])
def test_initial_response_lost_confirm_requires_both_objects(system, key):
    s = system
    args = dict(**s.params, raw=session(0))
    s.bucket.fault = key
    with pytest.raises(s.api.Held) as exc:
        s.api.provision(**args)
    assert exc.value.__context__ is None and str(exc.value) == "Session unavailable"
    s.bucket.calls.clear()
    if key == HEAD:
        s.api.confirm(**args)
    else:
        with pytest.raises(s.api.Held):
            s.api.confirm(**args)
    with pytest.raises(s.api.Held):
        s.api.provision(**args)
    assert all(op == "get" for op, _ in s.bucket.calls)


def test_rollback_cannot_grant_new_access(ready):
    s = ready
    before = s.bucket.data[HEAD]
    assert s.run(lambda: 0) == ("unused", 0)
    s.bucket.data[HEAD] = before
    with pytest.raises(s.api.Held):
        s.run(lambda: pytest.fail("rolled back"), 2)
    with pytest.raises(s.api.Held):
        s.api.confirm(**s.params, raw=session(0))


@pytest.mark.parametrize("step", [1, 2, 3, 4, 5])
@pytest.mark.parametrize("problem", ["response_lost", "no_revision", "conflicting_read"])
def test_uncertain_write_never_retries(ready, model, step, problem):
    s = ready
    old = s.bucket.put_object
    puts = []

    def injected(**kwargs):
        puts.append(kwargs["Key"])
        result = old(**kwargs)
        if len(puts) == step:
            if problem == "response_lost":
                raise TimeoutError("synthetic-storage-detail")
            if problem == "no_revision":
                return {}
            getter = s.bucket.get_object

            def conflict(**kw):
                s.bucket.get_object = getter
                return {**getter(**kw), "ETag": '"other"'}

            s.bucket.get_object = conflict
        return result

    s.bucket.put_object = injected

    def entry():
        _login(env=ENV)
        return 0

    if step == 5:
        assert s.run(entry) == ("blocked", 0)
    else:
        with pytest.raises(s.api.Held) as exc:
            s.run(entry)
        assert not exc.value.__context__ and str(exc.value) == "Session unavailable"
    assert len(puts) == step

    def never():
        pytest.fail("ambiguous continuation")

    if step == 5:
        assert s.run(never) == ("prior", None)
    else:
        with pytest.raises(s.api.Held):
            s.run(never, 2)


def test_owner_failure_overrides_apparent_product_success(ready, model):
    _, peer = model
    peer.fault = "wrong"

    def partial():
        with pytest.raises(RuntimeError):
            _login(env=ENV)
        return 0

    assert ready.run(partial) == ("blocked", 0)
    with pytest.raises(ready.api.Held):
        ready.run(lambda: pytest.fail("continued"), 2)
    assert peer.clients == 1


def test_claim_binding_and_closed_job_set(ready):
    s = ready

    def never():
        pytest.fail("unqualified")

    for kwargs in (
        {"account": "another"},
        {"key": Fernet.generate_key()},
        {"repo": 7},
        {"job": "ci"},
        {"job": "check-garmin-connection"},
        {"run": True},
        {"run": 0},
        {"repo": False},
    ):
        with pytest.raises(s.api.Held):
            s.run(never, **kwargs)
    assert not any(op == "put" for op, _ in s.bucket.calls)
    assert s.run(lambda: 4) == ("unused", 4)
    with pytest.raises(s.api.Held):
        s.run(never, job="activity-refresh")


def test_initial_capacity_is_checked_before_claim(ready):
    s = ready
    s.limits["max_writes_per_run"] = 4
    with pytest.raises(s.api.Held):
        s.run(lambda: pytest.fail("entered without capacity"))
    assert FIRST not in s.bucket.data


def test_another_rotation_needs_four_free_before_post(ready, model):
    _, peer = model
    ready.limits["max_writes_per_run"] = 7

    def product():
        reader = _login(env=ENV)
        peer.expired.add("sample-access-1")
        with pytest.raises(RuntimeError):
            reader.get_activity_page("2024-03-01", "2024-03-01")
        return 1

    assert ready.run(product) == ("blocked", 1)
    assert peer.version == 1


def test_inactive_stores_other_buckets_and_reserved_keys_cannot_bypass(ready):
    s = ready
    before = s.store()
    later = []

    def product():
        store = s.store()
        later.append(store)
        with pytest.raises(R2BudgetError):
            store.put(HEAD, b"x", "application/json")
        with pytest.raises(R2BudgetError):
            before.put("extra", b"x", "application/json")
        with pytest.raises(R2BudgetError):
            R2Store(client=s.bucket, bucket="different")
        with pytest.raises(s.api.Held):
            s.run(lambda: pytest.fail("nested entry"), 2)
        return 0

    assert s.run(product) == ("unused", 0)
    with pytest.raises(R2BudgetError):
        later[0].new_stage()
    before.put("normal", b"x", "application/json")


@pytest.mark.parametrize("status", ["AccessDenied", "InternalError"])
def test_unconfirmed_absence_stops_before_writes(system, status):
    s = system

    def denied(**kwargs):
        raise ClientError({"Error": {"Code": status}}, "GetObject")

    s.bucket.get_object = denied
    with pytest.raises(s.api.Held):
        s.api.provision(**s.params, raw=session(0))
    assert not s.bucket.data and not s.bucket.calls


def test_claim_race_rejects_second_writer_before_entry(ready):
    s = ready
    put = s.bucket.put_object

    def compete(**kwargs):
        assert kwargs["IfNoneMatch"] == "*" and kwargs["Key"] == FIRST
        put(**{**kwargs, "Body": b"concurrent"})
        return put(**kwargs)

    before = s.bucket.data[HEAD]
    s.bucket.put_object = compete
    with pytest.raises(s.api.Held):
        s.run(lambda: pytest.fail("lost claim"))
    assert s.bucket.data[HEAD] == before
    assert s.bucket.data[FIRST][0] == b"concurrent"


def test_second_renewal_with_exact_space_for_product_and_close(ready, model):
    s = ready
    _, peer = model
    s.limits["max_writes_per_run"] = 9

    def entry():
        reader = _login(env=ENV)
        peer.expired.add("sample-access-1")
        assert reader.get_activity_page("2024-03-01", "2024-03-01") == []
        product = s.store()
        assert product.remaining_write_attempts == 1
        product.put("row", b"x", "application/json")
        assert s.store().remaining_write_attempts == 0
        return 0

    assert s.run(entry) == ("renewed", 0)
    assert sum(op == "put" for op, _ in s.bucket.calls) == 9
    assert s.run(lambda: int(_login(env=ENV).account_identity != ACCOUNT), 2) == ("unchanged", 0)
    assert peer.version == peer.clients == 2
