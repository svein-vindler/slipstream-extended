from datetime import UTC, date, datetime, timedelta

from test_fresh_night_bulk_followup import qualify
from test_history_baseline_integration import sdk_store
from test_morning_reference_cache import seeded
from test_recent_night_production import NightServer, clock

from pipeline import night_followup
from pipeline.night_products import normalize_args, storage_key


def test_scheduled_entry_three_dates_keeps_ten_products_and_no_extra_garmin(tmp_path, monkeypatch):
    first = date(2026, 9, 30)
    server, _ = seeded("2026-09-21", 9, server=NightServer())
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    for i in range(3):
        day = first + timedelta(days=i)
        clock(monkeypatch, day.isoformat())
        now = datetime.combine(day, datetime.min.time(), UTC) + timedelta(hours=7)
        g = qualify(sdk_store(server), day.isoformat(), now)
        before = list(g.calls)

        def forbidden():
            raise AssertionError("Cache introduced a Garmin call")

        import pipeline.fresh_night_references as fresh

        with monkeypatch.context() as phase:
            phase.setattr(fresh.tempfile, "mkdtemp", lambda i=i, **kw: str(tmp_path / str(i)))
            result = night_followup.run_morning(store=sdk_store(server), login=forbidden, now=now)
        report = result["baseline_refresh"]
        assert report["status"] == "complete" and report["coverage"]["coverage_complete"]
        assert report["selected_remaining"] == 0 and report["wholeDataVerified"] is False
        assert report["calendar_refresh"] == {"status": "not_run", "reason": "separate_history"}
        assert g.calls == before
        if i:
            assert report["source_cache"]["adopted_sources"] >= 30
        for width in (7, 28, 30, 90, 365):
            for channel in ("heart_rate", "hrv"):
                args = normalize_args(
                    period="custom",
                    start_date=(day - timedelta(days=width - 1)).isoformat(),
                    end_date=day.isoformat(),
                    channel=channel,
                )
                assert storage_key(args) in server.objects


# Correction is tested from the same prepublication state in both variants.
def test_older_correction_recomputes_same_products_as_cache_disabled(tmp_path, monkeypatch):
    import copy
    import json

    from pipeline import morning_source_cache
    from pipeline.fresh_night_references import refresh_current_night
    from pipeline.history_state import encoded

    day = date(2026, 9, 30)
    clock(monkeypatch, day.isoformat())
    now = datetime(2026, 9, 30, 7, tzinfo=UTC)
    server, _ = seeded("2026-09-21", 9, server=NightServer())
    qualify(sdk_store(server), day.isoformat(), now)
    refresh_current_night(sdk_store(server), day.isoformat(), now=now, folder=tmp_path / "cold")
    target = "health/hrv/2026/09/2026-09-21.json"
    old = json.loads(server.objects[target][0])
    old["readings"][0]["hrv_ms"] = 68
    sdk_store(server).put(target, encoded(old), "application/json")
    ordinary = NightServer()
    ordinary.objects = copy.deepcopy(server.objects)
    ordinary.metadata = copy.deepcopy(server.metadata)
    keys = {
        storage_key(
            normalize_args(
                period="custom",
                start_date=(day - timedelta(days=width - 1)).isoformat(),
                end_date=day.isoformat(),
                channel=channel,
            )
        )
        for width in (7, 28, 30, 90, 365)
        for channel in ("heart_rate", "hrv")
    }
    before = {key: body for key, body in server.objects.items() if key in keys}
    cached = refresh_current_night(
        sdk_store(server), day.isoformat(), now=now, folder=tmp_path / "corrected"
    )

    class CacheOff:
        def __init__(self, *args):
            pass

        def seed(self, *args):
            pass

        def save(self, *args):
            pass

        def report(self):
            return {"status": "disabled_fixture", "adopted_sources": 0}

    with monkeypatch.context() as phase:
        phase.setattr(morning_source_cache, "MorningSourceCache", CacheOff)
        baseline = refresh_current_night(
            sdk_store(ordinary), day.isoformat(), now=now, folder=tmp_path / "ordinary"
        )
    assert cached["status"] == baseline["status"] == "complete"
    assert cached["products_written"] == baseline["products_written"]
    assert cached["products_unchanged"] == baseline["products_unchanged"]
    assert cached["source_cache"]["adopted_sources"] > 20
    actual = {key: body for key, body in server.objects.items() if key in keys}
    expected = {key: body for key, body in ordinary.objects.items() if key in keys}
    assert actual == expected and len(actual) == 10
    changed = {key for key, body in actual.items() if body != before[key]}
    seven = {
        storage_key(
            normalize_args(
                period="custom",
                start_date=(day - timedelta(days=6)).isoformat(),
                end_date=day.isoformat(),
                channel=c,
            )
        )
        for c in ("heart_rate", "hrv")
    }
    assert changed == set(actual) - seven
