"""Exercise the dated child boundary without any live transports."""

import json
from types import SimpleNamespace

import pytest
from test_connect_session import ACCOUNT, session
from test_history_auth_transport import DAY, allow_auth
from test_history_auth_transport import fixture as fixture
from test_managed_session import HEAD
from test_managed_session import ready as ready
from test_managed_session import system as system

from pipeline import history_collect, history_source
from pipeline.history_state import DurabilityError, Stop, digest, encoded, write
from pipeline.sources.history_owner import require_history_owner


@pytest.fixture
def dated(tmp_path, monkeypatch):
    for key in ("GARMINTOKENS", "GARMINTOKENS_FILE", "SLIPSTREAM_CONNECT_KEY"):
        monkeypatch.delenv(key, raising=False)
    return make_date(tmp_path, ACCOUNT, "2020-01-02")


def make_date(tmp_path, account, day):
    plan = {
        "account_sha256": digest(account.encode()),
        "provider": "legacy",
        "targets": [{"date": day, "stream": "hr"}],
    }
    job = SimpleNamespace(folder=tmp_path, plan=plan, plan_sha=digest(encoded(plan)))
    run = "1" * 32
    folder = tmp_path / "runs" / run / day
    folder.mkdir(parents=True)
    common = dict(run=run, plan=job.plan_sha, nonce=digest(b"proof"))
    write(tmp_path / "OWNER.lock", dict(**common, phase="collect"))
    intent = dict(
        **common, date=day, streams=["hr"], archive_reload=False, max_http=8, max_seconds=90
    )
    binding = write(folder / "INTENT.json", intent)
    args = dict(job=job, run=run, day=day, handoff=encoded({"nonce": "proof"}), binding=binding)
    return folder, args


def fake_read(self, stream):
    assert self.chosen.managed
    assert require_history_owner(self.chosen.account).current() == session(0)
    return {"date": self.intent["date"], "stream": stream, "status": "empty_unresolved"}


def test_controlled_date(ready, dated, monkeypatch):
    monkeypatch.setattr(history_source.HistorySource, "read", fake_read)
    folder, args = dated
    assert history_collect.managed_date_phase(**args, **ready.params) == 0
    assert json.loads((folder / "RECEIPT.json").read_bytes())["status"] == "complete"
    assert json.loads((folder / "SESSION.json").read_bytes()) == {
        "intent_sha256": args["binding"],
        "session": "unchanged",
        "data_exit": 0,
    }
    assert b"sample-refresh" not in b"".join(p.read_bytes() for p in folder.iterdir())


@pytest.mark.parametrize(
    "bad", ["nonce", "binding", "account", "GARMINTOKENS", "GARMINTOKENS_FILE"]
)
def test_admission_before_claim(ready, dated, monkeypatch, bad):
    folder, args = dated
    args.update(ready.params)
    if bad == "nonce":
        args["handoff"] = encoded({"nonce": "wrong"})
    elif bad == "account":
        args["account"] = "wrong"
    elif bad == "binding":
        args["binding"] = "b" * 64
    else:
        monkeypatch.setenv(bad, "")
    with pytest.raises(Stop):
        history_collect.managed_date_phase(**args)
    assert not ready.bucket.calls
    assert [p.name for p in folder.iterdir()] == ["INTENT.json"]


@pytest.mark.parametrize("failure", ["prior", "lost_finish"])
def test_unconfirmed_session_is_not_a_success(ready, dated, monkeypatch, failure):
    monkeypatch.setattr(history_source.HistorySource, "read", fake_read)
    folder, args = dated
    if failure == "prior":
        assert ready.api.execute_history(
            **ready.params, binding=args["binding"], entry=lambda: 0
        ) == ("unused", 0)
    else:
        ready.bucket.fault = HEAD
    with pytest.raises(DurabilityError):
        history_collect.managed_date_phase(**args, **ready.params)
    assert not (folder / "SESSION.json").exists()
    assert (folder / "RECEIPT.json").exists() == (failure == "lost_finish")


def test_real_guarded_date_and_following_hosted_login(system, fixture, tmp_path, monkeypatch):
    original, sends, saved, clock, state = fixture
    params = {**system.params, "account": original.chosen.account}
    folder, args = make_date(tmp_path, params["account"], DAY)
    system.api.provision(**params, raw=original.chosen.credential())
    allow_auth(state)
    state.auth_value["refresh_token"] = "synthetic-rotated"
    monkeypatch.setattr(history_source, "Clock", lambda: clock)
    assert history_collect.managed_date_phase(**args, **params) == 0
    assert json.loads((folder / "SESSION.json").read_bytes())["session"] == "renewed"
    receipt = json.loads((folder / "RECEIPT.json").read_bytes())
    assert receipt["HTTP"] == 4 and receipt["targets"][0]["status"] == "ready"

    def hosted():
        from pipeline.sources.garmin import _login

        reader = _login(
            env={"GARMIN_ACCOUNT": params["account"], "GARMIN_CONNECT_SESSION": "managed"}
        )
        assert reader.account_identity == params["account"]
        return 0

    assert system.api.execute(**params, run=1, job="refresh", entry=hosted) == ("unchanged", 0)
    assert [m for m, _, _ in sends] == ["POST", "GET", "GET", "GET", "GET", "GET"]
    assert "synthetic-rotated" not in repr(saved)
    assert b"synthetic-rotated" not in b"".join(p.read_bytes() for p in folder.iterdir())


def test_slow_claim_consumes_the_date_window(system, fixture, tmp_path, monkeypatch):
    original, sends, _, clock, state = fixture
    params = {**system.params, "account": original.chosen.account}
    folder, args = make_date(tmp_path, params["account"], DAY)
    system.api.provision(**params, raw=original.chosen.credential())
    allow_auth(state)
    monkeypatch.setattr(history_source, "Clock", lambda: clock)
    claim = system.api._Hub.claim

    def slow_claim(*args):
        clock.sleep(60)
        return claim(*args)

    monkeypatch.setattr(system.api._Hub, "claim", slow_claim)
    with pytest.raises((Stop, DurabilityError)):
        history_collect.managed_date_phase(**args, **params)
    assert sends == []
    assert not (folder / "SESSION.json").exists()
