"""History and hosted jobs must contend for the same encrypted session."""

from contextvars import copy_context

import pytest
from test_connect_session import ACCOUNT, ENV, session
from test_managed_session import HEAD, PREFIX
from test_managed_session import ready as ready
from test_managed_session import system as system

from pipeline.sources.garmin import _login

BINDING = "a" * 64


def history(s, entry, binding=BINDING):
    return s.api.execute_history(**s.params, binding=binding, entry=entry)


def owner():
    from pipeline.sources.history_owner import require_history_owner

    return require_history_owner(ACCOUNT)


def test_history_to_hosted_and_back(ready):
    def archive():
        o = owner()
        assert o.current() == session(0)
        o.begin()
        o.stage(session(1))
        o.commit()
        return 2

    def hosted():
        from pipeline.sources.owner_adapter import _active

        o = _active.get().owner
        assert o.current() == session(1)
        o.begin()
        o.stage(session(2))
        o.commit()
        return 0

    def last():
        assert owner().current() == session(2)
        return 0

    assert history(ready, archive) == ("renewed", 2)
    assert ready.run(hosted) == ("renewed", 0)
    assert history(ready, last, "b" * 64) == ("unchanged", 0)
    before = ready.bucket.data.copy()
    assert history(ready, lambda: pytest.fail("duplicate")) == ("prior", None)
    assert ready.run(lambda: pytest.fail("duplicate")) == ("prior", None)
    assert ready.bucket.data == before
    assert len([k for k in before if k.startswith(PREFIX + "claim/")]) == 3


@pytest.mark.parametrize("binding", [0, True, None, "1", "abc", "F" * 64, "a" * 63, "a" * 65])
def test_invalid_identity_has_no_io(ready, binding):
    with pytest.raises(ready.api.Held):
        history(ready, lambda: pytest.fail("invalid"), binding)
    assert not ready.bucket.calls


def test_bindings_are_disjoint_and_expire(ready):
    captured = []

    def archive():
        from pipeline.sources.history_owner import require_history_owner

        captured.extend([owner(), copy_context()])
        with pytest.raises(RuntimeError):
            _login(env=ENV)
        with pytest.raises(RuntimeError):
            require_history_owner("other")
        return 0

    def hosted():
        with pytest.raises(RuntimeError):
            owner()
        return 0

    assert history(ready, archive) == ("unused", 0)
    with pytest.raises(RuntimeError):
        captured[0].current()
    with pytest.raises(RuntimeError):
        captured[1].run(owner)
    assert ready.run(hosted) == ("unused", 0)
    with pytest.raises(ready.api.Held):
        ready.run(lambda: pytest.fail("wrong route"), job="history-archive", number=7)


@pytest.mark.parametrize("history_first", [True, False])
def test_existing_claim_blocks_the_other_host(ready, history_first):
    hub = ready.api._Hub(**ready.params)
    if history_first:
        holder = hub.claim("history:" + BINDING, "history-archive")
    else:
        holder = hub.claim(5, "refresh")
    try:
        with pytest.raises(ready.api.Held):
            (ready.run if history_first else lambda fn: history(ready, fn))(
                lambda: pytest.fail("collision")
            )
    finally:
        holder.stop()


@pytest.mark.parametrize("fault", ["renewing", "staged", "stop", "timeout"])
def test_ambiguous_history_never_falls_back(ready, fault):
    def archive():
        o = owner()
        o.current()
        if fault == "timeout":
            ready.bucket.fault = HEAD
        elif fault == "stop":
            o.stop()
        else:
            o.begin()
            if fault == "staged":
                o.stage(session(1))
        return 2

    assert history(ready, archive) == ("blocked", 2)
    ready.bucket.fault = None
    if fault == "timeout":
        # The simulated store committed the final head before losing its reply.
        assert history(ready, lambda: pytest.fail("duplicate")) == ("prior", None)
        assert ready.run(lambda: 0) == ("unused", 0)
        return
    for run in [ready.run, lambda fn: history(ready, fn, "b" * 64)]:
        with pytest.raises(ready.api.Held):
            run(lambda: pytest.fail("ambiguous outcome"))
