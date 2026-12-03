import json
import time
from datetime import UTC, datetime

from test_fresh_night_bulk_followup import qualify
from test_history_baseline_integration import sdk_store
from test_recent_night_production import NightServer, clock
from test_rolling_reference_sources import seeded as _seeded

from pipeline.fresh_night_references import refresh_current_night


def seeded(first, days, contexts=False, *, server=None):
    """Both repository histories expose the same synthetic bodies via different helpers."""
    original, source = _seeded(first, days, contexts=contexts)
    target = NightServer() if server is None else server
    target.objects, target.metadata = original.objects, original.metadata
    return target, source


def test_repeated_morning_reuses_unchanged_source_bodies(tmp_path, monkeypatch):
    day = "2026-09-30"
    clock(monkeypatch, day)
    server, _ = seeded("2026-09-21", 9, server=NightServer())
    s = sdk_store(server)
    now = datetime(2026, 9, 30, 7, tzinfo=UTC)
    g = qualify(s, day, now)
    calls = list(g.calls)
    runs = []
    for i in range(3):
        s = sdk_store(server)
        start = len(server.calls)
        t = time.perf_counter()
        result = refresh_current_night(s, day, now=now, folder=tmp_path / str(i))
        wire = server.calls[start:]
        source_gets = sum(
            verb == "GET" and not query.get("list-type") and key.startswith("health/")
            for verb, key, query in wire
        )
        runs.append(
            dict(
                source_gets=source_gets,
                seconds=time.perf_counter() - t,
                status=result["status"],
                selected_remaining=result["selected_remaining"],
            )
        )
    print(json.dumps(runs))
    assert g.calls == calls
    assert all(v["status"] == "complete" and v["selected_remaining"] == 0 for v in runs)
    assert runs[1]["source_gets"] < runs[0]["source_gets"] // 2
    assert runs[2]["source_gets"] == runs[1]["source_gets"]
