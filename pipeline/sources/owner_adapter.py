"""Owner-internal DI adapter for one serial reader. Never export the facade to a job."""

import json
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from functools import wraps
from importlib.metadata import version
from urllib.parse import urlsplit

from ..garmin_sdk import CURRENT_SDK_VERSION
from .provider_config import MAX_CREDENTIAL_BYTES, validate_account
from .training_readiness import ReadinessRead

_active = ContextVar("connect_owner", default=None)

_PROFILE = "/userprofile-service/socialProfile"
_SETTINGS = "/userprofile-service/userprofile/user-settings"
_TOKEN = "https://diauth.garmin.com/di-oauth2-service/oauth/token"


class Held(RuntimeError):
    """The owner must resolve this job without attempting another send."""


def _accepted(value):
    return value is None or value is True


def _require(ok):
    if not ok:
        raise Held("Connect owner stopped")


def _unique(pairs):
    obj = {}
    for key, value in pairs:
        _require(key not in obj)
        obj[key] = value
    return obj


def _invalid(_):
    raise Held("Connect owner stopped")


def _decode(text):
    return json.loads(text, object_pairs_hook=_unique, parse_constant=_invalid)


def _session(text):
    _require(type(text) is str and len(text.encode()) <= MAX_CREDENTIAL_BYTES)
    data = _decode(text)
    _require(type(data) is dict and set(data) == {"di_token", "di_refresh_token", "di_client_id"})
    for field in data.values():
        _require(
            type(field) is str
            and field
            and field.isascii()
            and field.isprintable()
            and " " not in field
        )
    return data


def _object(response):
    _require(response.status_code == 200)
    data = _decode(response.content.decode("utf-8"))
    _require(type(data) is dict and response.json() == data)
    _require(not {"error", "errors", "errorCode"}.intersection(data))
    return data


def _guarded(method):
    @wraps(method)
    def call(self, *args, **kwargs):
        try:
            _require(not self.stopped)
            return method(self, *args, **kwargs)
        except Exception:  # noqa: BLE001 - fail closed on every owner or SDK error.
            self.stop()
        # Leave the exception handler before crossing back into the SDK.
        raise Held("Connect owner stopped")

    return call


class _Binding:
    def __init__(self, owner):
        self.owner = owner
        self.account = validate_account(owner.account)
        self.reader = None
        self.stopped = False
        self.pending = False
        self.verified = False
        self.stream_metrics = None

    def stop(self):
        if not self.stopped:
            self.stopped = True
            with suppress(Exception):
                self.owner.stop()

    def guard_stream(self, read):
        # Serial owner. Keep the original bounded reader's status and close
        # handling. Only a Held before it receives a response needs fallback
        # metrics, counted at the actual send rather than at the outer guard.
        @wraps(read)
        def guarded(day):
            failure = ReadinessRead("source_error")
            self.stream_metrics = failure.metrics
            try:
                result = read(day)
            except Held:
                return failure
            except Exception:
                if failure.metrics["fitness_http_attempts"]:
                    self.stop()
                raise  # In particular, never translate a redirect policy failure.
            finally:
                self.stream_metrics = None
            if result.status != "available":
                self.stop()
            return result

        return guarded

    def check(self):
        _require(_active.get() is self and not self.stopped and _accepted(self.owner.check()))
        _require(self.owner.account == self.account)

    def confirm(self):
        self.check()
        _require(self.client.dumps() == self.image)
        if not self.pending:
            _require(_session(self.owner.current()) == _session(self.image))
        self.check()

    @_guarded
    def renew(self, url, **kwargs):
        self.confirm()
        _require(not self.pending and url == self.client._di_token_url == _TOKEN)
        previous = _session(self.image)
        _require(
            kwargs["data"]
            == {
                "grant_type": "refresh_token",
                "client_id": previous["di_client_id"],
                "refresh_token": previous["di_refresh_token"],
            }
        )
        _require(_accepted(self.owner.begin()))
        self.check()
        kwargs["allow_redirects"] = False
        response = self.post(url, **kwargs)
        self.check()
        data = _object(response)
        _require(data.get("client_id", previous["di_client_id"]) == previous["di_client_id"])
        updated = {
            "di_token": data["access_token"],
            "di_refresh_token": data.get("refresh_token", previous["di_refresh_token"]),
            "di_client_id": previous["di_client_id"],
        }
        image = json.dumps(updated)
        _session(image)
        _require(
            self.client._extract_client_id_from_jwt(updated["di_token"])
            in (None, previous["di_client_id"])
        )
        self.check()
        _require(_accepted(self.owner.stage(image)))
        self.image = image
        self.pending = True
        self.verified = False
        self.check()
        return response

    @_guarded
    def read(self, method, url, **kwargs):
        self.confirm()
        _require(method == "GET" and kwargs.get("allow_redirects") is False)
        path = urlsplit(url).path
        if path != _PROFILE and self.pending:
            # An in-flight read renewed. Verify once through the same GET allowlist.
            self.client.connectapi(_PROFILE)
            self.confirm()
        _require(path == _PROFILE or self.verified)
        _require(kwargs["headers"]["Authorization"] == "Bearer " + _session(self.image)["di_token"])
        self.check()
        stream = kwargs.get("stream") is True
        if stream:
            _require(self.stream_metrics is not None)
            self.stream_metrics["fitness_http_attempts"] += 1
        response = self.get(method, url, **kwargs)
        try:
            self.confirm()
            if stream:
                return response  # bounded_read closes even rejected responses.
            if path == _PROFILE:
                _require(_object(response).get("displayName") == self.account)
                if self.pending:
                    self.check()
                    _require(_accepted(self.owner.commit()))
                    self.pending = False
                    self.confirm()
                self.verified = True
            elif path == _SETTINGS:
                _require(type(_object(response).get("userData")) is dict)
            else:
                _require(response.status_code in (200, 204))
        except Exception:
            # A bounded reader cannot close a stream it did not receive.
            if stream:
                with suppress(Exception):
                    response.close()
                    self.stream_metrics["response_closed"] = True
            raise
        return response

    @_guarded
    def json_read(self, path, **kwargs):
        # Include JSON decoding in the fail-stop boundary even on direct client calls.
        return self.decode(path, **kwargs)

    @_guarded
    def require_account(self, account):
        _require(self.account == validate_account(account))
        self.check()

    @_guarded
    def login(self, account):
        self.require_account(account)
        if self.reader is not None:
            self.confirm()
            return self.reader
        _require(version("garminconnect") == CURRENT_SDK_VERSION == "0.3.22")
        data = _session(self.owner.current())
        # The SDK serializes in this order, irrespective of the input key order.
        self.image = json.dumps(
            {k: data[k] for k in ("di_token", "di_refresh_token", "di_client_id")}
        )
        from garminconnect.client import Client

        from .garmin import _new_connect
        from .garmin_readonly import ReadOnlyGarmin

        sdk = _new_connect()
        self.client = c = sdk.client
        _require(type(c) is Client and c._tokenstore_path is None and c._di_token_url == _TOKEN)
        self.post = c._http_post
        self.get = c._api_session.request
        c._http_post = self.renew
        c._api_session.request = self.read
        # The SDK's outer retry decorator logs the path (sometimes the account).
        # Retain the same Client calls, behind both original read-only guards.
        self.decode = c.connectapi
        c.connectapi = self.json_read
        sdk.connectapi = c.connectapi
        sdk.download = c.download
        facade = ReadOnlyGarmin(sdk, track_provider=True, _stream_guard=self.guard_stream)
        sdk.login(self.image)
        self.confirm()
        _require(self.verified and not self.pending and facade.account_identity == self.account)
        self.reader = facade
        return facade


@contextmanager
def bind_owner(owner):
    """Bind one already exclusive, serial owner. The caller owns claim and finish."""
    _require(_active.get() is None)
    binding = _Binding(owner)
    token = _active.set(binding)
    try:
        yield
    finally:
        # A copied context or retained reader must not survive its owning scope.
        binding.stopped = True
        _active.reset(token)


def require_owner(account):
    binding = _active.get()
    _require(binding is not None)
    binding.require_account(account)


def managed_login(account):
    binding = _active.get()
    _require(binding is not None)
    return binding.login(account)
