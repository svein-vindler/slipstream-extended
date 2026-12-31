"""Exclusive, fail-closed Connect session for a trusted serial CLI invocation."""

from __future__ import annotations

import base64
import json
import os
import re
import threading
from collections.abc import Callable
from functools import wraps
from uuid import uuid4

from botocore.exceptions import ClientError
from cryptography.fernet import Fernet

from .r2_store import R2Store, missing_object, serial_writes
from .sources.history_owner import bind_history_owner
from .sources.owner_adapter import _decode, _session, bind_owner
from .sources.provider_config import validate_account

LIMIT = 2_000_000
MEDIA = "application/octet-stream"
_HISTORY = "history-archive"
_ROTATION = "session-key-change"
JOBS = frozenset(
    (
        "refresh",
        "activity-refresh",
        "scheduled-activity-backfill",
        "scheduled-health-detail-backfill",
        "scheduled-hrv-backfill",
        "activity-backfill",
        "granular-pilot",
    )
)


def _valid_job(run, job):
    if job == _HISTORY:
        return re.fullmatch("history:[0-9a-f]{64}", run) is not None
    return (
        (job in JOBS or job == _ROTATION)
        and re.fullmatch("[1-9][0-9]{0,18}", run) is not None
        and int(run) < 2**63
    )


class Held(RuntimeError):
    """Requires independent reconciliation. Never retry automatically."""


def _need(condition):
    if not condition:
        raise Held("Session unavailable")


def _neutral(fn):
    @wraps(fn)
    def guarded(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except Exception:  # noqa: BLE001 - never export a storage or session exception
            pass
        raise Held("Session unavailable")

    return guarded


class _Hub:
    def __init__(self, account, key, repo):
        self.account = validate_account(account)
        _need(type(repo) is int and 0 < repo < 2**63)
        _need(type(key) is bytes and len(key) == 44)
        self.repo = repo
        self.box = Fernet(key)
        self.prefix = f"private-session/v1/{repo}/"
        self.head = self.prefix + "head"
        self.marker = self.prefix + "provision"
        self.store = R2Store()

    def _seal(self, kind, value):
        return self.box.encrypt(
            json.dumps([kind, self.repo, self.account, value], separators=(",", ":")).encode()
        )

    def _open(self, kind, item):
        decoded = _decode(self.box.decrypt(item.data).decode("utf-8"))
        _need(
            type(decoded) is list
            and len(decoded) == 4
            and type(decoded[1]) is int
            and decoded[:3] == [kind, self.repo, self.account]
        )
        return decoded[3]

    def _get(self, name):
        item = self.store.get_snapshot(name, max_bytes=LIMIT)
        _need(item.revision and item.content_type == MEDIA and item.encoding is None)
        return item

    def _absent(self, name):
        try:
            self._get(name)
        except ClientError as exc:
            if missing_object(exc):
                return
            raise
        raise Held("Session unavailable")

    def _admit(self, count):
        _need(self.store.can_write_group(attempts=count, byte_count=count * LIMIT) is True)

    def _write(self, name, data, previous=None):
        _need(0 < len(data) <= LIMIT)
        receipt = (
            self.store.create_with_receipt(name, data, MEDIA)
            if previous is None
            else self.store.put_if_revision(name, data, MEDIA, revision=previous)
        )
        _need(receipt.accepted is True and receipt.revision)
        item = self._get(name)
        _need(item.revision == receipt.revision and item.data == data)
        return item

    def _ready(self):
        item = self._get(self.head)
        state = self._open("head", item)
        _need(
            type(state) is dict
            and set(state) == {"phase", "current", "jobs", "seed"}
            and type(state["seed"]) is str
            and len(state["seed"]) == 32
            and state["phase"] == "ready"
        )
        _session(state["current"])
        jobs = state["jobs"]
        _need(
            type(jobs) is dict
            and len(jobs) <= 8192
            and all(_valid_job(k, v) for k, v in jobs.items())
        )
        # The append-only job order is the order of numbered claim slots.
        # A rotation's claim doubles as the provision marker under the new key.
        for seq, (run, job) in enumerate(reversed(jobs.items())):
            if job == _ROTATION:
                number = len(jobs) - seq
                marker = self._get(self.prefix + f"claim/{number:05d}")
                _need(self._open("rotation", marker) == [number, run, state["seed"]])
                break
        else:
            _need(self._open("provision", self._get(self.marker)) == state["seed"])
        return item, state

    def claim(self, run, job):
        item, state = self._ready()
        jobs = state["jobs"]
        if str(run) in jobs:
            _need(jobs[str(run)] == job)
            return None
        _need(len(jobs) < 8192)
        seq = len(jobs) + 1
        nonce = uuid4().hex
        self._admit(5)
        # Never replace a claim, even if the head is rolled back or a caller died.
        self._write(self.prefix + f"claim/{seq:05d}", self._seal("claim", [seq, run, job, nonce]))
        _need(self._get(self.head) == item)
        return _Owner(self, run, job, nonce, item, state)


@_neutral
def provision(*, account: str, key: bytes, repo: int, raw: str) -> None:
    """Create only. A missing head after any initial mark requires investigation."""
    _session(raw)
    hub = _Hub(account, key, repo)
    hub._absent(hub.marker)
    hub._absent(hub.head)
    hub._absent(hub.prefix + "claim/00001")
    hub._admit(2)
    seed = uuid4().hex
    hub._write(hub.marker, hub._seal("provision", seed))
    state = dict(phase="ready", current=raw, jobs={}, seed=seed)
    hub._write(hub.head, hub._seal("head", state))


@_neutral
def confirm(*, account: str, key: bytes, repo: int, raw: str) -> None:
    """Read-only confirmation of an unused initial installation."""
    expected = _session(raw)
    hub = _Hub(account, key, repo)
    _, state = hub._ready()
    _need(not state["jobs"] and _session(state["current"]) == expected)
    hub._absent(hub.prefix + "claim/00001")


@_neutral
def rotate(*, account: str, key: bytes, new_key: bytes, repo: int, run: int) -> None:
    """Move a ready session under a fresh key without exporting the decrypted session."""
    _need(type(run) is int and 0 < run < 2**63)
    hub = _Hub(account, key, repo)
    new_box = Fernet(new_key)
    _need(type(new_key) is bytes and len(new_key) == 44)
    _need(base64.urlsafe_b64decode(key) != base64.urlsafe_b64decode(new_key))
    item, state = hub._ready()
    jobs = state["jobs"]
    _need(str(run) not in jobs and len(jobs) < 8192)
    number = len(jobs) + 1
    jobs[str(run)] = _ROTATION
    hub.box = new_box
    head = hub._seal("head", state)
    _need(len(head) <= LIMIT)
    hub._admit(2)
    # Compete for the same create-only slot as both data routes. Only the
    # conditional head replacement changes which key can open the session.
    marker = hub._seal("rotation", [number, str(run), state["seed"]])
    hub._write(hub.prefix + f"claim/{number:05d}", marker)
    hub._write(hub.head, head, item.revision)
    _need(hub._ready()[1] == state)


@_neutral
def verify_rotation(*, account: str, key: bytes, repo: int, run: int) -> None:
    """Confirm exactly the named setup run before any subsequent job starts."""
    _need(type(run) is int and 0 < run < 2**63)
    hub = _Hub(account, key, repo)
    item, state = hub._ready()
    jobs = state["jobs"]
    _need(jobs and next(reversed(jobs.items())) == (str(run), _ROTATION))
    hub._absent(hub.prefix + f"claim/{len(jobs) + 1:05d}")
    _need(hub._get(hub.head) == item)


class _Owner:
    def __init__(self, hub, run, job, nonce, item, state):
        self.hub = hub
        self.account = hub.account
        self.run = run
        self.job = job
        self.nonce = nonce
        self.item = item
        self.state = state
        self.closed = False
        self.pid = os.getpid()
        self.thread = threading.current_thread()
        self.status = "unused"

    def _save(self, phase, **updates):
        state = dict(self.state, phase=phase, **updates)
        if phase == "ready":
            state.pop("active", None)
        else:
            state["active"] = [self.run, self.job, self.nonce]
        if phase == "verified":
            del state["candidate"]
        self.item = self.hub._write(
            self.hub.head, self.hub._seal("head", state), self.item.revision
        )
        self.state = state

    def check(self):
        _need(not self.closed and self.account == self.hub.account)
        _need(self.pid == os.getpid() and self.thread is threading.current_thread())

    def current(self):
        self.check()
        _need(self.state["phase"] in ("ready", "verified"))
        if self.status == "unused":
            self.status = "unchanged"
        return self.state["current"]

    def begin(self):
        self.current()
        self.hub._admit(4)
        self._save("renewing")

    def stage(self, raw):
        self.check()
        _need(self.state["phase"] == "renewing")
        _need(_session(raw)["di_client_id"] == _session(self.state["current"])["di_client_id"])
        self._save("staged", candidate=raw)

    def commit(self):
        self.check()
        _need(self.state["phase"] == "staged")
        self._save("verified", current=self.state["candidate"])
        self.status = "renewed"

    def stop(self):
        self.closed = True

    def finish(self):
        self.check()
        _need(self.state["phase"] in ("ready", "verified"))
        jobs = dict(self.state["jobs"])
        jobs[str(self.run)] = self.job
        self._save("ready", jobs=jobs)
        self.stop()


@_neutral
def execute(
    *, account: str, key: bytes, repo: int, run: int, job: str, entry: Callable[[], int]
) -> tuple[str, int | None]:
    """One trusted job. Session status is independent of the product exit code."""
    _need(
        type(job) is str
        and job in JOBS
        and type(run) is int
        and 0 < run < 2**63
        and callable(entry)
    )
    hub = _Hub(account, key, repo)
    with serial_writes(hub.store, prefix="private-session/", reserve_bytes=LIMIT):
        return _run(hub, run, job, entry)


@_neutral
def execute_history(
    *, account: str, key: bytes, repo: int, binding: str, entry: Callable[[], int]
) -> tuple[str, int | None]:
    """Claim one immutable dated intent, distinct from any hosted run ID."""
    _need(type(binding) is str and re.fullmatch("[0-9a-f]{64}", binding) and callable(entry))
    hub = _Hub(account, key, repo)
    with serial_writes(hub.store, prefix="private-session/", reserve_bytes=LIMIT):
        return _run(hub, "history:" + binding, _HISTORY, entry)


def _run(hub, run, job, entry):
    owner = hub.claim(run, job)
    if owner is None:
        return "prior", None
    try:
        bind = bind_history_owner if job == _HISTORY else bind_owner
        with bind(owner):
            code = entry()
        _need(type(code) is int)
        try:
            owner.finish()
        except Exception:  # noqa: BLE001 - preserve product outcome, never retry a close
            return "blocked", code
        return owner.status, code
    finally:
        owner.stop()
