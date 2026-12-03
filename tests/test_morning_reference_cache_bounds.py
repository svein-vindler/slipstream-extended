import gzip
import json

import pytest
from test_morning_reference_cache import seeded
from test_recent_night_production import NightServer
from test_reference_workset import declaration, inventory
from test_rolling_reference_sources import sdk_store

from pipeline.history_state import encoded
from pipeline.morning_source_cache import MorningSourceCache
from pipeline.reference_workset import ReferenceWorkset


def setup(tmp):
    server, _ = seeded("2026-10-23", 3, contexts=True, server=NightServer())
    binding, targets = declaration(["2026-10-25"])
    folder = tmp / "cold"
    folder.mkdir()
    work = ReferenceWorkset.create(folder / "work", binding, targets)
    s = sdk_store(server)
    inventory(work, s, folder)
    work.fetch_missing(s, max_items=400, admit_fetch=lambda row: True)
    work.seal_sources()
    cache = MorningSourceCache(s, binding["storage_target_sha256"], "UTC", "2026-10-25", folder)
    cache.save(work)
    assert cache.written
    return server, binding, targets, work, cache.key


def warm(tmp, server, binding, targets):
    folder = tmp / "warm"
    folder.mkdir()
    work = ReferenceWorkset.create(folder / "work", binding, targets)
    store = sdk_store(server)
    inventory(work, store, folder)
    cache = MorningSourceCache(store, binding["storage_target_sha256"], "UTC", "2026-10-25", folder)
    return work, store, cache


@pytest.mark.parametrize(
    "bad", ["missing", "gzip", "hash", "stale", "target", "duplicate", "nested"]
)
def test_known_missing_stale_corrupt_or_conflicting_cache_fetches_canonical(tmp_path, bad):
    server, binding, targets, old, key = setup(tmp_path)
    raw = gzip.decompress(server.objects[key][0])
    value = json.loads(raw)
    if bad == "missing":
        del server.objects[key]
    else:
        if bad == "gzip":
            body = b"not a gzip"
        elif bad == "nested":
            body = gzip.compress(b"[" * 1100 + b"0" + b"]" * 1100, mtime=0)
        else:
            if bad == "hash":
                next(iter(value["sources"].values()))["sha256"] = "0" * 64
            if bad == "stale":
                value["day"] = "2026-10-01"
            if bad == "target":
                value["target"] = "f" * 64
            body = encoded(value)
            if bad == "duplicate":
                body = b'{"schema":1,' + body[1:]
            body = gzip.compress(body, mtime=0)
        sdk_store(server).put(key, body, "application/json", encoding="gzip")
    work, store, cache = warm(tmp_path, server, binding, targets)
    cache.seed(work)
    assert cache.adopted == 0
    result = work.fetch_missing(store, max_items=400, admit_fetch=lambda row: True)
    assert result["fetched"] == len(work.required_sources()) > 0
    assert {k: v["sha256"] for k, v in work._sources.items()} == {
        k: v["sha256"] for k, v in old._sources.items()
    }


@pytest.mark.parametrize(
    "change", ["revision", "size", "missing", "gzip_selected", "json_preferred", "context_new"]
)
def test_fresh_inventory_selection_overrides_cached_version_and_format(tmp_path, change):
    server, binding, targets, old, key = setup(tmp_path)
    source = "health/hrv/2026/10/2026-10-23.json"
    snap = server.objects[source]
    if change == "revision":
        server.objects[source] = (snap[0], '"new-revision"')
    elif change == "size":
        server.objects[source] = (snap[0] + b" ", snap[1])
    elif change == "missing":
        del server.objects[source]
    elif change == "gzip_selected":
        del server.objects[source]
        sdk_store(server).put(
            source + ".gz", gzip.compress(snap[0], mtime=0), "application/json", encoding="gzip"
        )
    elif change == "json_preferred":
        sdk_store(server).put(
            source + ".gz", gzip.compress(snap[0], mtime=0), "application/json", encoding="gzip"
        )
        # Exact .json remains selected; presence of an alternative must never displace it.
    else:
        name = next(k for k in server.objects if k.startswith("health/night-context/"))
        import hashlib

        old_context = name
        value = json.loads(server.objects[old_context][0])
        value['previous_context_id'] = value.pop('context_id')
        value['created_at'] = value['created_at'].replace('T12:', 'T13:')
        value['travel'] = True
        identity = 'nctx-' + hashlib.sha256(
            json.dumps(dict(sorted(value.items())), ensure_ascii=False, separators=(',', ':')).encode()
        ).hexdigest()[:24]
        value['context_id'] = identity
        stamp = value['created_at'].replace('-', '').replace(':', '').replace('.', '').removesuffix('Z')
        new_context = name.rsplit('/', 1)[0] + '/' + stamp + '-' + identity + '.json'
        assert new_context > old_context
        sdk_store(server).put(new_context, encoded(value), 'application/json')
        assert server.objects[new_context][1] != server.objects[old_context][1]
    work, store, cache = warm(tmp_path, server, binding, targets)
    cache.seed(work)
    selected = {r["key"]: r for r in work.required_sources()}
    if change == "missing":
        assert source not in selected and source not in work._sources
    if change == "gzip_selected":
        assert source not in selected and source + ".gz" in selected
    if change == "json_preferred":
        assert source in work._sources and source + ".gz" not in selected
    if change in ("revision", "size"):
        assert source not in work._sources
    if change == 'context_new':
        assert new_context in selected and old_context not in selected
        assert new_context not in work._sources and old_context not in work._sources
        assert cache.adopted == len(selected) - 1
    pending = sum(v["status"] != "present" for v in work.required_sources())
    before_fetch = len(server.calls)
    result = work.fetch_missing(store, max_items=400, admit_fetch=lambda row: True)
    assert result["fetched"] == pending
    if change == 'context_new':
        assert pending == result['fetched'] == 1
        gets = [key for method, key, query in server.calls[before_fetch:]
                if method == 'GET' and not query.get('list-type')]
        assert gets == [new_context]
        assert work._sources[new_context]['revision'] == server.objects[new_context][1]
    work.seal_sources()
    ReferenceWorkset.open(work.folder, binding)


def test_optional_real_budget_shortage_no_cache_put_and_no_reset(tmp_path):
    server, binding, targets, work, key = setup(tmp_path)
    store = sdk_store(server)
    cache = MorningSourceCache(
        store, binding["storage_target_sha256"], "UTC", "2026-10-26", tmp_path
    )
    store.max_writes_per_run = 0
    before = dict(store.operations)
    cache.save(work)
    assert cache.status == "write_budget_pending" and store.operations["put"] == before["put"]
    assert store.max_writes_per_run == 0 and work._source_seal


def test_known_cas_conflict_has_one_attempt_and_no_retry(tmp_path):
    server, binding, targets, work, key = setup(tmp_path)
    store = sdk_store(server)
    cache = MorningSourceCache(
        store, binding["storage_target_sha256"], "UTC", "2026-10-26", tmp_path
    )
    server.objects[key] = (server.objects[key][0], '"concurrent-cache-version"')
    before = dict(store.operations)
    cache.save(work)
    assert cache.status == "write_conflict" and store.operations["put"] == before["put"] + 1
    assert server.objects[key][1] == '"concurrent-cache-version"'


def test_unknown_cache_put_and_authorization_read_are_not_misses(tmp_path, monkeypatch):
    from botocore.exceptions import ClientError

    server, binding, targets, work, key = setup(tmp_path)
    store = sdk_store(server)
    cache = MorningSourceCache(
        store, binding["storage_target_sha256"], "UTC", "2026-10-26", tmp_path
    )

    def unknown(*a, **kw):
        raise TimeoutError("synthetic unknown PUT")

    monkeypatch.setattr(store, "put_if_revision", unknown)
    with pytest.raises(TimeoutError):
        cache.save(work)

    def denied(*a, **kw):
        raise ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")

    monkeypatch.setattr(store, "get_snapshot", denied)
    with pytest.raises(ClientError):
        MorningSourceCache(store, binding["storage_target_sha256"], "UTC", "2026-10-26", tmp_path)


@pytest.mark.parametrize("failure", ["put_unknown", "readback_changed", "missing_revisions"])
def test_physical_cache_write_unknown_or_changed_readback_never_retries(tmp_path, failure):
    from pipeline.history_state import Stop

    server, binding, targets, work, key = setup(tmp_path)
    store = sdk_store(server)
    cache = MorningSourceCache(
        store, binding["storage_target_sha256"], "UTC", "2026-10-26", tmp_path
    )
    send = store.client._endpoint.http_session.send
    attempts = []

    def transport(request):
        response = send(request)
        if request.method == "PUT" and "/cache/night-reference-sources/" in request.url:
            attempts.append(1)
            if failure == "put_unknown":
                raise TimeoutError("synthetic lost acknowledgement after committed PUT")
            if failure == "readback_changed":
                server.objects[key] = (b"changed readback", '"concurrent-after-write"')
        if failure == "missing_revisions" and "/cache/night-reference-sources/" in request.url:
            for header in list(response.headers):
                if header.lower() == "etag":
                    del response.headers[header]
        return response

    store.client._endpoint.http_session.send = transport
    before, size = store.operations["put"], store._write_bytes
    with pytest.raises(TimeoutError if failure == "put_unknown" else Stop):
        cache.save(work)
    assert len(attempts) == 1 and store.operations["put"] == before + 1
    assert store._write_bytes > size and not cache.written
