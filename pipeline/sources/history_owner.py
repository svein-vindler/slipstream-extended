"""A serial, archive-only binding for a trusted dated-history host."""

from contextlib import contextmanager
from contextvars import ContextVar

from .owner_adapter import _active, _require
from .provider_config import validate_account

_history = ContextVar("history_owner", default=None)


class _Scope:
    def __init__(self, owner):
        self.owner = owner
        self.account = validate_account(owner.account)


@contextmanager
def bind_history_owner(owner):
    """The host owns the exclusive claim and must close it after this scope."""
    _require(_active.get() is None and _history.get() is None)
    scope = _Scope(owner)
    token = _history.set(scope)
    try:
        yield
    finally:
        # Context copies can outlive the original call.
        scope.owner = None
        _history.reset(token)


def require_history_owner(account):
    scope = _history.get()
    _require(scope is not None and scope.owner is not None and _active.get() is None)
    owner = scope.owner
    _require(scope.account == account == owner.account)
    result = owner.check()
    _require(result is None or result is True)
    return owner
