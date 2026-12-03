import gzip
from datetime import UTC, datetime

import pytest
from test_fresh_night_bulk_followup import qualify
from test_history_baseline_integration import sdk_store
from test_morning_reference_cache import seeded
from test_recent_night_production import NightServer, clock

from pipeline.fresh_night_references import refresh_current_night
from pipeline.history_state import digest, encoded
from pipeline.morning_source_cache import MAX_PACKED
from pipeline.rolling_reference_cli import _target


@pytest.mark.parametrize("bad", ["oversize", "deep"])
def test_known_bad_derivative_preserves_actual_canonical_publication(tmp_path, monkeypatch, bad):
    day = "2026-09-30"
    clock(monkeypatch, day)
    now = datetime(2026, 9, 30, 7, tzinfo=UTC)

    class CacheServer(NightServer):
        def send(self, request):
            if request.method == "PUT" and "/cache/night-reference-sources/" in request.url:
                self.cache_headers.append({str(k).lower(): v for k, v in request.headers.items()})
            return super().send(request)

    server, _ = seeded("2026-09-27", 3, server=CacheServer())
    server.cache_headers = []
    store = sdk_store(server)
    g = qualify(store, day, now)
    calls = list(g.calls)
    key = (
        "cache/night-reference-sources/v1/"
        + digest(encoded([_target(store), "Europe/Oslo"]))
        + ".json.gz"
    )
    body = (
        b"x" * (MAX_PACKED + 1)
        if bad == "oversize"
        else gzip.compress(b"[" * 1100 + b"0" + b"]" * 1100, mtime=0)
    )
    store.put(key, body, "application/json", encoding="gzip")
    before = len(server.cache_headers)
    result = refresh_current_night(sdk_store(server), day, now=now, folder=tmp_path / "fresh")
    assert result["status"] == "complete" and result["products_written"] == 10
    assert result["selected_remaining"] == 0 and g.calls == calls
    writes = server.cache_headers[before:]
    if bad == "oversize":
        assert result["source_cache"]["status"] == "oversize_not_saved" and not writes
    else:
        assert result["source_cache"]["status"] == "invalid_or_stale"
        assert (
            len(writes) == 1 and "if-match" in writes[0] and result["source_cache"]["cache_written"]
        )
