"""Bounded late-night correction through the actual scheduled refresh entry."""

import copy
import hashlib
import json
from datetime import UTC, date, datetime, timedelta

import pytest
from test_history_baseline_integration import sdk_store
from test_recent_night_production import GeneralGarmin, NightServer, clock

from pipeline.health_sync import finalize_days, publish_completed_nights, store_day
from pipeline.night_baseline_refresh import refresh_recent_night_references
from pipeline.night_products import normalize_args, storage_key
from pipeline.signal_series import DailySignalCollector

TODAY = "2026-09-30"
ENDPOINT = "2026-09-29"


def run_receipted_refresh(monkeypatch, tmp_path, event, cron, server, source):
    from pipeline import actions_receipt, refresh
    from pipeline.actions_receipt_schema import validate_receipt

    receipt = tmp_path / "receipt.json"
    diagnostics = tmp_path / "diagnostics.json"
    entry = refresh.main
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "1")
    monkeypatch.setenv("GITHUB_SHA", "a" * 40)
    with monkeypatch.context() as test:
        test.setattr(
            refresh,
            "main",
            lambda: entry(store_factory=lambda: sdk_store(server), login=lambda: source),
        )
        assert (
            actions_receipt.main(
                [
                    "--workflow",
                    "refresh.yml",
                    "--receipt",
                    str(receipt),
                    "--",
                    "--workflow",
                    "--data-dir",
                    str(tmp_path / "data"),
                    "--diagnostics-file",
                    str(diagnostics),
                ]
            )
            == 0
        )
    data = validate_receipt(json.loads(receipt.read_bytes()))
    assert data["event"] == event and data["context_status"] == "valid"
    assert data["cron_expression"] == (cron or None)
    assert data["cron_timezone"] == ("Europe/Oslo" if cron else None)
    return json.loads(diagnostics.read_bytes())


def key(channel="heart_rate", endpoint=ENDPOINT, width=7):
    return storage_key(
        normalize_args(
            period="custom",
            channel=channel,
            end_date=endpoint,
            start_date=(date.fromisoformat(endpoint) - timedelta(days=width - 1)).isoformat(),
        )
    )


def seed_published(
    monkeypatch, *, missing_hr=False, missing_hrv=False, extra_endpoint=False, windows=(7,)
):
    clock(monkeypatch, ENDPOINT)
    server, source = NightServer(), GeneralGarmin()
    store = sdk_store(server)
    signals = DailySignalCollector(store)
    for offset in range(4):
        day = (date(2026, 9, 26) + timedelta(days=offset)).isoformat()
        raw = source.get_heart_rates(day)
        if missing_hr and day == ENDPOINT:
            raw["heartRateValues"] = []
        signals.collect(day, "heart_rate", raw)
        if offset:
            records = {}
            for stream, raw in (
                ("sleep", source.get_sleep_data(day)),
                ("hrv", source.get_hrv_data(day)),
            ):
                if missing_hrv and stream == "hrv" and day == ENDPOINT:
                    continue  # Ordinary normalizer rejects summary-only as not ready.
                records[stream] = [store_day(store, stream, day, raw)]
                finalize_days(store, stream, records[stream])
            publish_completed_nights(store, records)
    signals.publish(source_checks=True, refresh_references=False)
    result = refresh_recent_night_references(
        store,
        wake_dates=[ENDPOINT, "2026-09-28"] if extra_endpoint else [ENDPOINT],
        rolling_windows=list(windows),
    )
    assert result["selected_remaining"] == 0 and key() in server.objects
    source.calls.clear()
    return server


def night(monkeypatch, tmp_path, server, source, *, today=TODAY):
    tmp_path.mkdir(parents=True, exist_ok=True)
    clock(monkeypatch, today)
    monkeypatch.setattr("pipeline.sources.garmin_health.time.sleep", lambda _: None)
    for name, value in {
        "GITHUB_EVENT_NAME": "schedule",
        "REFRESH_EVENT": "schedule",
        "ACTIONS_CRON_EXPRESSION": "15 3 * * *",
        "REFRESH_SCHEDULED_MODE": "",
        "GITHUB_RUN_ID": "601",
        "TRAINING_READINESS_ENABLED": "false",
    }.items():
        monkeypatch.setenv(name, value)
    from pipeline import night_reference_corrections, refresh

    monkeypatch.setattr(night_reference_corrections, "datetime", refresh.datetime)
    return run_receipted_refresh(monkeypatch, tmp_path, "schedule", "15 3 * * *", server, source)


def test_night_repairs_only_already_published_older_product_after_late_hr(monkeypatch, tmp_path):
    server = seed_published(monkeypatch)
    original = server.objects[key()][0]

    class LateGarmin(GeneralGarmin):
        def get_heart_rates(self, day):
            raw = super().get_heart_rates(day)
            if day == ENDPOINT:
                raw["heartRateValues"].append(
                    [int(datetime(2026, 9, 29, 2, tzinfo=UTC).timestamp() * 1000), 61]
                )
            return raw

    source = LateGarmin()
    result = night(monkeypatch, tmp_path, server, source)
    print(
        json.dumps(
            {
                "night_status": result["status"],
                "calls": len(server.calls),
                "published_products": sum("/baseline/" in name for name in server.objects),
            }
        )
    )
    assert server.objects[key()][0] != original, (
        "Late valid night HR left the published reference stale"
    )


class ChangedGarmin(GeneralGarmin):
    def __init__(self, change="hr", source_day=ENDPOINT):
        super().__init__()
        self.change, self.source_day = change, source_day

    def get_heart_rates(self, day):
        raw = super().get_heart_rates(day)
        if day == self.source_day and self.change in {"hr", "day_pulse", "current"}:
            clock = (
                "23:30:00"
                if day < ENDPOINT
                else "12:00:00"
                if self.change == "day_pulse"
                else "02:00:00"
            )
            raw["heartRateValues"].append(
                [int(datetime.fromisoformat(day + "T" + clock + "+00:00").timestamp() * 1000), 61]
            )
        return raw

    def get_hrv_data(self, day):
        raw = super().get_hrv_data(day)
        if day == ENDPOINT and self.change == "hrv":
            raw["hrvReadings"][0]["hrvValue"] = 58
        return raw

    def get_sleep_data(self, day):
        raw = super().get_sleep_data(day)
        if day == ENDPOINT and self.change == "sleep":
            raw["dailySleepDTO"]["sleepEndTimestampGMT"] = day + "T05:30:00Z"
            raw["dailySleepDTO"]["sleepTimeSeconds"] = 28800
            raw["sleepLevels"][0]["endGMT"] = day + "T05:30:00Z"
        return raw


def product_puts(server):
    return [name for verb, name, query in server.calls if verb == "PUT" and "/baseline/" in name]


def correction_state(server):
    from pipeline.night_reference_corrections import KEY

    return json.loads(server.objects[KEY][0])


@pytest.mark.parametrize(
    "change,source_day,channels",
    [
        ("hr", "2026-09-28", {"heart_rate"}),
        ("hr", ENDPOINT, {"heart_rate"}),
        ("hrv", ENDPOINT, {"hrv"}),
        ("sleep", ENDPOINT, {"heart_rate", "hrv"}),
    ],
)
def test_exact_channel_endpoint_and_affected_wake_receipt(
    monkeypatch, tmp_path, change, source_day, channels
):
    server = seed_published(monkeypatch, extra_endpoint=True)
    before = {name: value for name, value in server.objects.items() if "/baseline/" in name}
    server.calls.clear()
    result = night(monkeypatch, tmp_path, server, ChangedGarmin(change, source_day))
    assert result["status"] == "complete"
    assert set(product_puts(server)) == {key(channel) for channel in channels}
    assert all(
        server.objects[name] == value
        for name, value in before.items()
        if name not in product_puts(server)
    )
    state = correction_state(server)
    assert state["pending"] == {} and state["inflight"] is None
    assert {item["args"]["channel"] for item in state["last_completed"]} == channels
    for item in state["last_completed"]:
        body, revision = server.objects[item["key"]]
        value = json.loads(body)
        assert item["revision"] == revision and item["sha256"] == hashlib.sha256(body).hexdigest()
        assert item["readback_verified"] and item["included_wake_dates"] == [ENDPOINT]
        assert item["excluded_wake_dates"] == []
        assert ENDPOINT not in {row["wake_date"] for row in value["excluded"]}
        assert value["args"]["end_date"] == ENDPOINT and value["nights_requested"] == 7


def test_late_previously_empty_night_is_actually_included(monkeypatch, tmp_path):
    server = seed_published(monkeypatch, missing_hr=True)
    old = json.loads(server.objects[key()][0])
    assert ENDPOINT in {item["wake_date"] for item in old["excluded"]}
    night(monkeypatch, tmp_path, server, ChangedGarmin())
    updated = json.loads(server.objects[key()][0])
    assert updated["contributing_nights"] == old["contributing_nights"] + 1
    assert ENDPOINT not in {item["wake_date"] for item in updated["excluded"]}
    assert correction_state(server)["last_completed"][0]["included_wake_dates"] == [ENDPOINT]


@pytest.mark.parametrize(
    "change,source_day", [("same", ENDPOINT), ("day_pulse", ENDPOINT), ("current", TODAY)]
)
def test_same_daytime_or_current_raw_data_does_not_rebuild_history(
    monkeypatch, tmp_path, change, source_day
):
    from pipeline import night_reference_corrections as correction

    server = seed_published(monkeypatch)
    old = {name: value for name, value in server.objects.items() if "/baseline/" in name}
    server.calls.clear()
    source = ChangedGarmin(change, source_day)
    result = night(monkeypatch, tmp_path, server, source)
    assert result["status"] == "complete" and product_puts(server) == []
    assert all(server.objects[name] == value for name, value in old.items())
    assert correction.KEY not in server.objects


@pytest.mark.parametrize("write_room", [0, 4])
def test_known_budget_pending_survives_later_date_without_republishing(
    monkeypatch, tmp_path, write_room
):
    from pipeline import night_reference_corrections as correction

    server = seed_published(monkeypatch)
    original = server.objects[key()]
    real = correction.run

    def bounded(store, **kwargs):
        maximum = store.max_writes_per_run
        store.max_writes_per_run = write_room
        try:
            return real(store, **kwargs)
        finally:
            store.max_writes_per_run = maximum

    with monkeypatch.context() as phase:
        phase.setattr(correction, "run", bounded)
        first = night(phase, tmp_path / "first", server, ChangedGarmin())
    assert first["status"] == "partial"
    assert server.objects[key()] == original
    pending = correction_state(server)
    assert len(pending["pending"]) == 1 and pending["inflight"] is None
    server.calls.clear()
    later = night(monkeypatch, tmp_path / "later", server, ChangedGarmin(), today="2026-10-05")
    assert later["status"] == "complete" and product_puts(server) == [key()]
    assert correction_state(server)["pending"] == {}
    server.calls.clear()
    night(monkeypatch, tmp_path / "again", server, ChangedGarmin(), today="2026-10-05")
    assert product_puts(server) == []


@pytest.mark.parametrize("applied", [False, True])
def test_unknown_product_attempt_remains_hold_without_retry(monkeypatch, tmp_path, applied):
    from urllib.parse import unquote, urlsplit

    from history_storage_fixture import BUCKET

    server = seed_published(monkeypatch)
    original = server.send
    attempted = []

    def uncertain(request):
        name = unquote(urlsplit(request.url).path).removeprefix("/" + BUCKET + "/")
        if request.method == "PUT" and name == key():
            attempted.append(name)
            if applied:
                original(request)
            raise TimeoutError("synthetic product outcome unknown")
        return original(request)

    with monkeypatch.context() as phase:
        phase.setattr(server, "send", uncertain)
        with pytest.raises(AssertionError):
            night(phase, tmp_path / "unknown", server, ChangedGarmin())
    state = correction_state(server)
    assert state["inflight"] is not None and state["pending"] and state["last_completed"] == []
    assert attempted == [key()]
    puts_before = len(product_puts(server))
    with pytest.raises(AssertionError):
        night(monkeypatch, tmp_path / "held", server, ChangedGarmin())
    assert len(product_puts(server)) == puts_before


@pytest.mark.parametrize("boundary", ["targets", "bytes"])
def test_nonadmitted_capacity_keeps_qualified_source_and_private_commit_proof(
    monkeypatch, tmp_path, boundary
):
    from pipeline import night_reference_corrections as correction

    server = seed_published(monkeypatch)
    old = server.objects[key()]
    monkeypatch.setattr(
        correction,
        "MAX_TARGETS" if boundary == "targets" else "MAX_BYTES",
        0 if boundary == "targets" else 65536,
    )
    result = night(monkeypatch, tmp_path, server, ChangedGarmin())
    assert result["status"] == "partial" and server.objects[key()] == old
    event = result["night_correction_admissions"][0]
    assert event["status"] == "not_admitted" and event["reason"] == "correction_post_capacity"
    assert event["source_commit"] is not None
    raw, revision = server.objects[event["source_key"]]
    assert event["source_commit"] == {
        "revision": revision,
        "sha256": hashlib.sha256(raw).hexdigest(),
    }
    assert correction.KEY not in server.objects


def test_unqualified_existing_product_does_not_roll_back_source_or_overwrite_it(
    monkeypatch, tmp_path
):
    server = seed_published(monkeypatch)
    store = sdk_store(server)
    store.put(key(), b'{"kind":"foreign-product"}', "application/json")
    old = server.objects[key()]
    result = night(monkeypatch, tmp_path, server, ChangedGarmin())
    assert result["status"] == "partial" and server.objects[key()] == old
    assert result["night_correction_admissions"][0]["reason"] == "existing_product_unqualified"
    assert result["night_correction_admissions"][0]["source_commit"] is not None


def test_full_canonical_queue_is_known_pending_not_unknown(monkeypatch, tmp_path):
    from pipeline import night_baseline_refresh as refresh
    from pipeline import night_reference_corrections as correction

    server = seed_published(monkeypatch)
    queue = json.loads(server.objects[refresh.QUEUE_KEY][0])
    # The ordinary source cohort's existing calendar slots already fit.
    # Fill only the remaining capacity, so this targets optional correction
    # activation rather than the unchanged raw-source queue admission guard.
    for offset in range(14):
        day = (date.fromisoformat(TODAY) - timedelta(days=offset)).isoformat()
        for name, (first, last) in refresh.affected_periods("signals", day).items():
            queue["pending"].setdefault(
                name,
                {
                    "start_date": first,
                    "end_date": last,
                    "phase": "dirty",
                    "sources": {},
                    "completed": {},
                },
            )
    for offset in range(130):
        if len(queue["pending"]) == refresh.MAX_PENDING:
            break
        day = date(2000 + offset // 12, offset % 12 + 1, 1).isoformat()
        name = "month/" + day[:7]
        first, last = refresh.affected_periods("hrv", day)[name]
        queue["pending"][name] = {
            "start_date": first,
            "end_date": last,
            "phase": "dirty",
            "sources": {},
            "completed": {},
        }
    sdk_store(server).put(refresh.QUEUE_KEY, json.dumps(queue).encode(), "application/json")
    result = night(monkeypatch, tmp_path, server, ChangedGarmin())
    assert result["status"] == "partial"
    state = correction_state(server)
    assert len(state["pending"]) == 1 and state["inflight"] is None
    retained = json.loads(server.objects[refresh.QUEUE_KEY][0])
    assert "month/2000-01" in retained["pending"]
    del retained["pending"]["month/2000-01"]
    sdk_store(server).put(refresh.QUEUE_KEY, json.dumps(retained).encode(), "application/json")
    corrected = correction.run(sdk_store(server), today="2026-10-05", timezone="Europe/Oslo")
    assert corrected["status"] == "complete" and correction_state(server)["pending"] == {}
    assert "month/2000-02" in json.loads(server.objects[refresh.QUEUE_KEY][0])["pending"]


def test_metadata_write_budget_does_not_spend_source_three_write_frame(monkeypatch):
    import gzip

    from pipeline import night_baseline_refresh as refresh
    from pipeline import night_reference_corrections as correction
    from pipeline.signal_series import prepare_signal_day, signal_key

    server = seed_published(monkeypatch)
    clock(monkeypatch, TODAY)
    store = sdk_store(server)
    store.max_writes_per_run = 3
    incoming = prepare_signal_day(
        ENDPOINT, {"heart_rate": ChangedGarmin().get_heart_rates(ENDPOINT)}
    )
    body = gzip.compress(json.dumps(incoming, separators=(",", ":")).encode(), mtime=0)
    before = server.objects[key()]
    with correction.capture(store, today=TODAY, timezone="Europe/Oslo") as captured:
        assert refresh.publish_source(
            store, signal_key(ENDPOINT), body, "application/json", encoding="gzip"
        )
    assert store._writes == 3 and server.objects[signal_key(ENDPOINT)][0] == body
    assert server.objects[key()] == before and correction.KEY not in server.objects
    event = captured.deferred[0]
    assert event["reason"] == "correction_admission_budget" and event["source_commit"] is not None


def test_clean_time_boundary_keeps_one_completed_product_and_resumes_exact_rest(
    monkeypatch, tmp_path
):
    import time
    from types import SimpleNamespace

    from pipeline import night_baseline_refresh as refresh
    from pipeline import night_reference_corrections as correction

    server = seed_published(monkeypatch, windows=(7, 28))
    real = refresh.refresh_pending
    now = time.monotonic
    offset = [0]

    def one(*args, **kwargs):
        kwargs["max_periods"] = 1
        value = real(*args, **kwargs)
        offset[0] = 901
        return value

    server.calls.clear()
    with monkeypatch.context() as phase:
        phase.setattr(correction, "time", SimpleNamespace(monotonic=lambda: now() + offset[0]))
        phase.setattr(refresh, "refresh_pending", one)
        first = night(phase, tmp_path / "first", server, ChangedGarmin())
    assert first["status"] == "partial" and len(product_puts(server)) == 1
    confirmed = product_puts(server)[0]
    before = server.objects[confirmed]
    state = correction_state(server)
    assert len(state["pending"]) == 1 and state["inflight"] is None
    assert len(state["last_completed"]) == 1
    server.calls.clear()
    later = night(monkeypatch, tmp_path / "later", server, ChangedGarmin(), today="2026-10-05")
    assert later["status"] == "complete" and len(product_puts(server)) == 1
    assert confirmed not in product_puts(server) and server.objects[confirmed] == before
    assert len(correction_state(server)["last_completed"]) == 2


def test_known_unqualified_admitted_product_never_becomes_recorded_unknown(monkeypatch, tmp_path):
    from pipeline import night_reference_corrections as correction

    server = seed_published(monkeypatch)
    real = correction.run

    def bounded(store, **kwargs):
        store.max_writes_per_run = 4
        return real(store, **kwargs)

    with monkeypatch.context() as phase:
        phase.setattr(correction, "run", bounded)
        night(phase, tmp_path / "pending", server, ChangedGarmin())
    sdk_store(server).put(key(), b'{"kind":"foreign-product"}', "application/json")
    corrupted = server.objects[key()]
    server.calls.clear()
    result = night(monkeypatch, tmp_path / "blocked", server, ChangedGarmin())
    assert result["status"] == "partial" and server.objects[key()] == corrupted
    state = correction_state(server)
    assert state["inflight"] is None and state["pending"] and product_puts(server) == []


@pytest.mark.parametrize("change", ["same", "day_pulse", "current"])
def test_noop_measurement_matches_ordinary_source_calls_without_history_work(
    monkeypatch, tmp_path, change
):
    import time
    from contextlib import contextmanager

    from pipeline import night_reference_corrections as correction

    original = seed_published(monkeypatch)
    runs = []

    @contextmanager
    def disabled(*args, **kwargs):
        yield None

    def no_tail(store):
        return {
            "status": "complete",
            "baseline_refresh": {"status": "not_run", "selected_remaining": 0},
        }

    for enabled in (False, True):
        server = NightServer()
        server.objects = copy.deepcopy(original.objects)
        server.metadata = copy.deepcopy(original.metadata)
        source = ChangedGarmin(change, TODAY if change == "current" else ENDPOINT)
        started = time.perf_counter()
        with monkeypatch.context() as phase:
            if not enabled:
                phase.setattr(correction, "capture", disabled)
                phase.setattr(correction, "run", no_tail)
            result = night(phase, tmp_path / str(enabled), server, source)
        calls = server.calls
        counts = {
            "GET": sum(v == "GET" and "list-type" not in q for v, k, q in calls),
            "LIST": sum(v == "GET" and "list-type" in q for v, k, q in calls),
            "PUT": sum(v == "PUT" for v, k, q in calls),
        }
        runs.append(
            {
                "enabled": enabled,
                "calls": source.calls,
                "counts": counts,
                "seconds": time.perf_counter() - started,
                "synthetic_fixed_lag_ms": 0,
            }
        )
        assert result["status"] == "complete" and product_puts(server) == []
        assert correction.KEY not in server.objects
        assert not any(
            v == "GET"
            and "list-type" in q
            and __import__("re").fullmatch(r"health/(?:sleep/v1|hrv|signals/v1)/[0-9]{4}/", k)
            for v, k, q in calls
        )
    assert runs[0]["calls"] == runs[1]["calls"]
    assert runs[1]["counts"]["GET"] - runs[0]["counts"]["GET"] <= 8
    assert runs[1]["counts"]["LIST"] - runs[0]["counts"]["LIST"] <= 4
    assert runs[0]["counts"]["PUT"] == runs[1]["counts"]["PUT"]
    print(json.dumps({"noop_measurement": change, "runs": runs}))


def test_existing_queue_reader_writer_preserves_separate_post(monkeypatch, tmp_path):
    from pipeline import night_baseline_refresh as refresh
    from pipeline import night_reference_corrections as correction

    server = seed_published(monkeypatch)
    night(monkeypatch, tmp_path, server, ChangedGarmin())
    post = server.objects[correction.KEY]
    io = refresh._IO(sdk_store(server))
    try:
        queue, revision = refresh._read_queue(io)
        assert not any("correction" in name for name in queue)
        refresh._save_queue(io, queue, revision)
    finally:
        io.close()
    assert server.objects[correction.KEY] == post


def test_two_changed_wakes_keep_respective_source_proofs_through_readback(monkeypatch, tmp_path):
    from pipeline import night_reference_corrections as correction

    server = seed_published(monkeypatch)

    class TwoWakes(GeneralGarmin):
        def get_hrv_data(self, day):
            value = super().get_hrv_data(day)
            if day in {"2026-09-28", ENDPOINT}:
                value["hrvReadings"][0]["hrvValue"] = 58
            return value

    real = correction.run
    captured = []

    def inspect_before_drain(store, **kwargs):
        captured.append(copy.deepcopy(correction_state(server)))
        return real(store, **kwargs)

    monkeypatch.setattr(correction, "run", inspect_before_drain)
    result = night(monkeypatch, tmp_path, server, TwoWakes())
    assert result["status"] == "complete"
    target = next(iter(captured[0]["pending"].values()))
    assert target["wake_dates"] == ["2026-09-28", ENDPOINT]
    for wake, triggers in target["triggers"].items():
        assert len(triggers) == 1
        proof = triggers[0]
        assert proof["key"].endswith("/" + wake + ".json")
        body, revision = server.objects[proof["key"]]
        assert proof["revision"] == revision and proof["sha256"] == hashlib.sha256(body).hexdigest()
    receipt = correction_state(server)["last_completed"][0]
    assert receipt["included_wake_dates"] == ["2026-09-28", ENDPOINT]
    assert receipt["excluded_wake_dates"] == [] and receipt["triggers"] == target["triggers"]


@pytest.mark.parametrize("remaining", [3, 4])
def test_optional_metadata_reads_preserve_three_source_readbacks(monkeypatch, remaining):
    import gzip

    from pipeline import night_baseline_refresh as refresh
    from pipeline import night_reference_corrections as correction
    from pipeline.signal_series import prepare_signal_day, signal_key

    server = seed_published(monkeypatch)
    clock(monkeypatch, TODAY)
    store = sdk_store(server)
    store._night_baseline_component_limits = {"get": 30, "list": 100, "put": 250}
    real = correction._Capture.plan

    def near_limit(self, io, *args):
        plan = real(self, io, *args)
        while io.counts()["get"] < 30 - remaining:
            io.get_snapshot(signal_key(ENDPOINT), max_bytes=262144)
        return plan

    monkeypatch.setattr(correction._Capture, "plan", near_limit)
    incoming = prepare_signal_day(
        ENDPOINT, {"heart_rate": ChangedGarmin().get_heart_rates(ENDPOINT)}
    )
    body = gzip.compress(json.dumps(incoming, separators=(",", ":")).encode(), mtime=0)
    with correction.capture(store, today=TODAY, timezone="Europe/Oslo") as observed:
        assert refresh.publish_source(
            store, signal_key(ENDPOINT), body, "application/json", encoding="gzip"
        )
    assert server.objects[signal_key(ENDPOINT)][0] == body and store._writes == 3
    assert correction.KEY not in server.objects
    assert observed.deferred[0]["reason"] == "correction_admission_read_budget"
    assert observed.deferred[0]["source_commit"] is not None


def test_discovery_cannot_use_the_last_three_source_reads(monkeypatch):
    import gzip

    from pipeline import night_baseline_refresh as refresh
    from pipeline import night_reference_corrections as correction
    from pipeline.signal_series import prepare_signal_day, signal_key

    server = seed_published(monkeypatch)
    clock(monkeypatch, TODAY)
    store = sdk_store(server)
    store._night_baseline_component_limits = {"get": 30, "list": 100, "put": 250}
    real = correction._Capture.plan

    def near_limit(self, io, *args):
        while io.counts()["get"] < 27:
            io.get_snapshot(signal_key(ENDPOINT), max_bytes=262144)
        return real(self, io, *args)

    monkeypatch.setattr(correction._Capture, "plan", near_limit)
    incoming = prepare_signal_day(
        ENDPOINT, {"heart_rate": ChangedGarmin().get_heart_rates(ENDPOINT)}
    )
    body = gzip.compress(json.dumps(incoming).encode(), mtime=0)
    with correction.capture(store, today=TODAY, timezone="Europe/Oslo") as observed:
        assert refresh.publish_source(
            store, signal_key(ENDPOINT), body, "application/json", encoding="gzip"
        )
    assert store._writes == 3 and correction.KEY not in server.objects
    event = observed.deferred[0]
    assert event["reason"] == "correction_discovery_budget" and event["source_commit"] is not None
    assert event["discovery_scope"]["eligibility"] == "not_evaluated"


def test_changed_sleep_does_not_claim_excluded_hrv_wake_was_included(monkeypatch, tmp_path):
    server = seed_published(monkeypatch, missing_hrv=True)

    class StillMissing(ChangedGarmin):
        def get_hrv_data(self, day):
            raw = super().get_hrv_data(day)
            if day == ENDPOINT:
                raw["hrvReadings"] = []
            return raw

    result = night(monkeypatch, tmp_path, server, StillMissing("sleep"))
    assert result["status"] == "partial"
    receipt = next(
        item
        for item in correction_state(server)["last_completed"]
        if item["args"]["channel"] == "hrv"
    )
    assert receipt["readback_verified"] and receipt["included_wake_dates"] == []
    assert [row["wake_date"] for row in receipt["excluded_wake_dates"]] == [ENDPOINT]
    value = json.loads(server.objects[receipt["key"]][0])
    assert ENDPOINT in {row["wake_date"] for row in value["excluded"]}


def test_cold_annual_branch_has_finite_progress_without_morning_cache(monkeypatch, tmp_path):
    from pipeline import night_reference_corrections as correction
    from pipeline.night_baseline_refresh import refresh_recent_night_references

    server = seed_published(monkeypatch)
    store = sdk_store(server)
    store._night_baseline_component_limits = dict(correction.LIMITS)
    result = refresh_recent_night_references(store, wake_dates=[ENDPOINT], rolling_windows=[365])
    assert result["selected_remaining"] == 0
    server.calls.clear()
    result = night(monkeypatch, tmp_path, server, ChangedGarmin())
    assert result["status"] == "complete"
    receipt = next(
        item
        for item in correction_state(server)["last_completed"]
        if item["args"]["start_date"] == "2025-09-30"
    )
    assert receipt["nights_requested"] == 365 and receipt["included_wake_dates"] == [ENDPOINT]
    assert receipt["readback_verified"] and receipt["key"] in product_puts(server)


def test_trigger_capacity_is_known_before_source_intent(monkeypatch, tmp_path):
    from pipeline import night_reference_corrections as correction

    server = seed_published(monkeypatch)
    real = correction.run

    def bounded(store, **kwargs):
        store.max_writes_per_run = 4
        return real(store, **kwargs)

    with monkeypatch.context() as phase:
        phase.setattr(correction, "run", bounded)
        night(phase, tmp_path / "first", server, ChangedGarmin())
    state = correction_state(server)
    row = next(iter(state["pending"].values()))
    proof = row["triggers"][ENDPOINT][0]
    row["triggers"][ENDPOINT] = [{**proof, "revision": '"test-' + str(i) + '"'} for i in range(28)]
    sdk_store(server).put(correction.KEY, json.dumps(state).encode(), "application/json")
    before = server.objects[correction.KEY]

    class Later(ChangedGarmin):
        def get_heart_rates(self, day):
            raw = super().get_heart_rates(day)
            if day == ENDPOINT:
                raw["heartRateValues"][-1][1] = 62
            return raw

    with monkeypatch.context() as phase:
        phase.setattr(correction, "run", lambda store: {"status": "partial"})
        result = night(phase, tmp_path / "later", server, Later())
    assert server.objects[correction.KEY] == before
    assert result["night_correction_admissions"][0]["reason"] == "correction_post_capacity"
    assert result["night_correction_admissions"][0]["source_commit"] is not None


def test_non_hr_signal_change_never_discovers_historical_products():
    from pipeline import night_reference_corrections as correction

    previous = {"channels": {"heart_rate": {"readings": []}, "stress": {"value": 4}}}
    incoming = copy.deepcopy(previous)
    incoming["channels"]["stress"]["value"] = 5

    class NoReads:
        def get_snapshot(self, *args, **kwargs):
            pytest.fail("Non-HR change must not discover historical sources/products")

    captured = correction._Capture(TODAY, "Europe/Oslo")
    assert (
        captured.plan(
            NoReads(), {"rolling": {}}, "signals", ENDPOINT, previous, incoming, "unused", "0" * 64
        )
        is None
    )
    assert captured.deferred == []


@pytest.mark.parametrize("marker", ["source_intent", "inflight"])
def test_recorded_unknown_metadata_remains_hold_without_any_new_put(monkeypatch, tmp_path, marker):
    from pipeline import night_reference_corrections as correction

    server = seed_published(monkeypatch)
    state, _ = correction._read(sdk_store(server), "Europe/Oslo")
    state[marker] = {"unknown": True}
    sdk_store(server).put(correction.KEY, json.dumps(state).encode(), "application/json")
    server.calls.clear()
    with pytest.raises(AssertionError):
        night(monkeypatch, tmp_path, server, ChangedGarmin())
    assert product_puts(server) == [] and correction_state(server)[marker] == {"unknown": True}


@pytest.mark.parametrize("damage", ["method", "crc", "truncated", "deflate"])
def test_full_stored_gzip_content_failure_preserves_source_commit(monkeypatch, tmp_path, damage):
    import gzip
    import zlib

    from pipeline import night_baseline_refresh as refresh
    from pipeline import night_reference_corrections as correction
    from pipeline.r2_store import R2ObjectSnapshot

    server = seed_published(monkeypatch)
    packed = bytearray(gzip.compress(server.objects[key()][0], mtime=0))
    if damage == "method":
        packed[2] = 0
    elif damage == "crc":
        packed[-8] ^= 1
    elif damage == "truncated":
        del packed[-4:]
    else:
        packed[10] |= 6  # Reserved DEFLATE block type, inside a valid gzip header.
    body = bytes(packed)
    expected = {
        "method": gzip.BadGzipFile,
        "crc": gzip.BadGzipFile,
        "truncated": EOFError,
        "deflate": zlib.error,
    }[damage]
    with pytest.raises(expected):
        refresh.decode_product_snapshot(
            R2ObjectSnapshot(body, '"test-revision"', "application/json", "gzip")
        )
    sdk_store(server).put(key(), body, "application/json", encoding="gzip")
    before = server.objects[key()]
    server.calls.clear()
    result = night(monkeypatch, tmp_path, server, ChangedGarmin())
    assert result["status"] == "partial" and server.objects[key()] == before
    assert product_puts(server) == [] and correction.KEY not in server.objects
    event = result["night_correction_admissions"][0]
    assert event["status"] == "not_admitted" and event["reason"] == "existing_product_unqualified"
    raw, revision = server.objects[event["source_key"]]
    assert event["source_commit"] == {
        "revision": revision,
        "sha256": hashlib.sha256(raw).hexdigest(),
    }
    # SDK has returned the complete stored object, including its actual length;
    # a transport/stream failure is not being injected or swallowed here.
    store = sdk_store(server)
    snapshot = store.get_snapshot(key(), max_bytes=262144)
    assert snapshot.data == body and snapshot.revision == before[1]
