"""Key changes are exclusive and never contact the provider."""

import os

import pytest
from cryptography.fernet import Fernet
from test_connect_entry import job as job
from test_connect_session import session
from test_managed_session import FIRST, HEAD, PREFIX, SEED
from test_managed_session import ready as ready
from test_managed_session import system as system


def test_move_latest_and_preserve_replay_history(ready):
    api = ready.api
    hub = api._Hub(**ready.params)
    holder = hub.claim(11, "refresh")
    holder.begin()
    holder.stage(session(2))
    holder.commit()
    holder.finish()
    before = ready.bucket.data.copy()
    key = Fernet.generate_key()
    target = {**ready.params, "key": key}
    ready.bucket.calls.clear()
    api.rotate(**ready.params, new_key=key, run=12)
    assert [k for op, k in ready.bucket.calls if op == "put"] == [PREFIX + "claim/00002", HEAD]
    for name in (FIRST, SEED):
        assert before[name] == ready.bucket.data[name]
    ready.bucket.calls.clear()
    api.verify_rotation(**target, run=12)
    with pytest.raises(api.Held):
        api.verify_rotation(**target, run=11)
    with pytest.raises(api.Held):
        ready.run(lambda: pytest.fail("old key"), 15)
    assert all(op == "get" for op, _ in ready.bucket.calls)
    assert ready.run(lambda: pytest.fail("replay"), 11, key=key) == ("prior", None)

    def check():
        from pipeline.sources.history_owner import require_history_owner

        assert require_history_owner(target["account"]).current() == session(2)
        return 0

    assert api.execute_history(**target, binding="d" * 64, entry=check) == ("unchanged", 0)
    assert ready.run(lambda: 0, 15, key=key) == ("unused", 0)
    with pytest.raises(api.Held):
        api.verify_rotation(**target, run=12)


@pytest.mark.parametrize("fault", ["same", "invalid", "occupied", "missing", "wrong", "collision"])
def test_refuse_before_changing_either_object(ready, fault):
    key = Fernet.generate_key()
    params = ready.params.copy()
    if fault == "same":
        key = params["key"]
    if fault == "invalid":
        key = b"abcd"
    if fault == "occupied":
        ready.api._Hub(**params).claim(71, "refresh")
    if fault == "missing":
        del ready.bucket.data[SEED]
    if fault == "wrong":
        params["account"] = "wrong"
    if fault == "collision":
        ready.run(lambda: 0, 72)
    before = ready.bucket.data.copy()
    with pytest.raises(ready.api.Held):
        ready.api.rotate(**params, new_key=key, run=72)
    assert ready.bucket.data == before


@pytest.mark.parametrize("key_name", [FIRST, HEAD])
def test_no_retry_after_unknown_write(ready, key_name):
    next_key = Fernet.generate_key()
    target = {**ready.params, "key": next_key}
    ready.bucket.fault = key_name
    with pytest.raises(ready.api.Held):
        ready.api.rotate(**ready.params, new_key=next_key, run=13)
    ready.bucket.fault = None
    with pytest.raises(ready.api.Held):
        ready.run(lambda: pytest.fail("stale key"))
    if key_name == HEAD:
        ready.api.verify_rotation(**target, run=13)
    else:
        with pytest.raises(ready.api.Held):
            ready.api.verify_rotation(**target, run=13)


def test_rotation_check_fails_if_guard_removed(ready):
    next_key = Fernet.generate_key()
    ready.api.rotate(**ready.params, new_key=next_key, run=13)
    del ready.bucket.data[FIRST]
    with pytest.raises(ready.api.Held):
        ready.run(lambda: pytest.fail("missing marker"), key=next_key)


@pytest.mark.parametrize("action", ["rotate", "verify-rotation"])
def test_exact_setup_modes(job, action, monkeypatch):
    ep, _, calls, select = job
    select("connect-session-setup")
    backend = ep._backend()
    monkeypatch.setattr(backend, "rotate", lambda **kw: calls.append(kw), raising=False)
    monkeypatch.setattr(backend, "verify_rotation", lambda **kw: calls.append(kw), raising=False)
    os.environ.update(
        SLIPSTREAM_CONNECT_MODE="migrating",
        SLIPSTREAM_SESSION_ACTION=action,
        SLIPSTREAM_CONNECT_NEXT_KEY=Fernet.generate_key().decode() if action == "rotate" else "",
        SLIPSTREAM_ROTATION_RUN="77" if action == "verify-rotation" else "",
    )
    assert ep.setup() == 0
    assert calls[0]["run"] == (123 if action == "rotate" else 77)
    assert ("new_key" in calls[0]) == (action == "rotate")
    assert "SLIPSTREAM_CONNECT_NEXT_KEY" not in os.environ
