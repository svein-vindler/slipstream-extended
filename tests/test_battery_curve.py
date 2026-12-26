"""Synthetic Garmin replies and a real conditional publication to a RAM-only client."""

from datetime import date

import pytest
from test_garmin_personal import Response, authenticated
from test_night_stress_collection import refresh_environment

from pipeline.native_night import NativeNightReader
from pipeline.r2_store import R2Store
from pipeline.signal_series import DailySignalCollector, signal_key
from pipeline.sources import garmin_health
from pipeline.sources.garmin_personal import PersonalGarmin

# Use the same fictional local day and Connect responses as the stress collector tests.
DAY = "2026-09-30"
T = 1790719200000
KEY = signal_key(DAY)
FIELD = "bodyBatteryValuesArray"
SIX = [[T + i * 300000, 30 + i % 30] for i in range(0, 288, 48)]
DENSE = [[T + i * 300000, 30 + i % 30] for i in range(288)]
ACCOUNT = "synthetic-account"


def personal(values):
    rows = [] if values is None else [{"date": DAY, FIELD: values, "charged": 89}]
    session = authenticated(
        ("GET", "/wellness-service/wellness/bodyBattery/reports/daily", Response(rows))
    )
    client = PersonalGarmin("synthetic-key", expected_account=ACCOUNT, session=session)
    result = client.get_body_battery(DAY, DAY)
    assert not session.rows
    return result


@pytest.fixture
def memory(monkeypatch):
    storage, client, *_ = refresh_environment(monkeypatch)
    client.get_heart_rates = lambda day: {
        "calendarDate": day,
        "heartRateValues": [[T, 67]],
    }
    client.get_stats = lambda day: {"totalSteps": 123, "bodyBatteryChargedValue": 18}
    return storage, client


def publish(memory, provider, values, *, selected=True):
    storage, client = memory
    connect = [
        {
            "date": DAY,
            FIELD: values if provider == "connect" else SIX,
            "charged": 17,
            "drained": 12,
            "highest": 95,
            "lowest": 5,
        }
    ]
    if provider == "connect" and values is None:
        connect = []
    client.get_body_battery = lambda first, last: connect
    store = R2Store(client=storage, bucket="synthetic-only")
    out = DailySignalCollector(store)
    rows = personal(values) if provider == "personal" else connect
    if selected:
        out.select_battery_curve(
            DAY,
            rows,
            provider=provider,
            connect_identity=ACCOUNT,
            selected_identity=ACCOUNT,
            timezone="Europe/Oslo",
        )

    d = date.fromisoformat(DAY)
    summary = garmin_health.fetch(
        d, d, request_pause=0, client=client, signal_sink=out.collect, collect_stress=True
    )
    result = out.publish(refresh_references=False)
    doc, _ = NativeNightReader(R2Store(client=storage, bucket="synthetic-only")).source(
        "signals", DAY
    )
    return doc["channels"], summary, result


def test_mixed_must_not_replace_good(memory):
    prior, _, _ = publish(memory, "connect", SIX)
    after, _, _ = publish(memory, "personal", [[T, None], [T, 99], [T + 300000, 61]])
    assert (
        after["body_battery"]["readings"][0]["value"]
        == prior["body_battery"]["readings"][0]["value"]
    )


@pytest.mark.parametrize("first,second", [("connect", "personal"), ("personal", "connect")])
def test_identical_curve_source_is_distinct(memory, first, second):
    before, _, _ = publish(memory, first, SIX)
    after, _, _ = publish(memory, second, SIX)
    old = before["body_battery"]
    new = after["body_battery"]
    assert new["source_sha256"] != old["source_sha256"]
    assert all(p["source_provider"] == second for p in new["readings"])


@pytest.mark.parametrize("first,second", [("connect", "personal"), ("personal", "connect")])
def test_earlier_provider_survives_partial(memory, first, second):
    before, _, _ = publish(memory, first, DENSE)
    after, _, _ = publish(memory, second, SIX)
    series = after["body_battery"]
    assert len(series["readings"]) == 288
    assert series["readings"][1].get("source_provider") == first
    assert series["readings"][1]["source_revision"] == before["body_battery"]["source_sha256"]
    assert series["readings"][0]["source_provider"] == second


def test_no_implicit_reassignment_after_selection(memory):
    before, _, _ = publish(memory, "personal", DENSE)
    after, _, stats = publish(memory, "connect", [[T, None], [T, 99]], selected=False)
    assert before["body_battery"] == after["body_battery"]
    assert stats["preserved_channels"] == 1


def test_unselected_day_ordinary_signals_and_connect_fields(memory):
    before, daily, _ = publish(memory, "connect", SIX, selected=False)
    assert before["heart_rate"]["readings"][0]["value"] == 67
    assert [r["value"] for r in before["stress"]["readings"]] == [0, 35]
    assert daily[0]["Body Battery Charged"] == 18
    assert daily[0]["Body Battery Highest"] == 95
    assert daily[0]["Body Battery Drained"] == 12
    old = before["body_battery"]
    assert len(old["readings"]) == 6 and "latest_curve_provider" not in old
    after, second, _ = publish(memory, "personal", DENSE)
    assert daily == second
    for key in ("heart_rate", "stress"):
        assert before[key] == after[key]
    assert len(after["body_battery"]["readings"]) == 288


@pytest.mark.parametrize("old,new", [("connect", "personal"), ("personal", "connect")])
@pytest.mark.parametrize(
    "gap,status",
    [
        (None, "absent"),
        ([], "empty"),
        ([[T, None], [T, None]], "empty"),
        ([[T, 98], [T, None]], "ambiguous"),
        ([[T, 98], [T, 97]], "ambiguous"),
        ([[T, None], [T, 98], [T, 97]], "ambiguous"),
    ],
)
def test_no_usable_incoming_keeps_previous_bytes(memory, old, new, gap, status):
    before, _, _ = publish(memory, old, SIX)
    storage = memory[0]
    body = storage.objects[KEY]["Body"]
    storage.reset()
    after, _, report = publish(memory, new, gap)
    assert report["battery_curve_check"]["status"] == status
    assert before == after and storage.objects[KEY]["Body"] == body
    assert KEY not in storage.writes and report["put_attempts"] == 0


@pytest.mark.parametrize("old,new", [("connect", "personal"), ("personal", "connect")])
def test_partial_duplicate_classes_and_real_correction(memory, old, new):
    prior, _, _ = publish(memory, old, SIX)
    a, b, c, d, e, f = (p[0] for p in SIX)
    rows = [
        [a // 1000, 91],
        [a, 91],
        [b, None],
        [b, 0],
        [c, 99],
        [c, 13],
        [d, None],
        [d, None],
        [e, None],
        [e, 22],
        [e, 61],
        [f, 0],
    ]
    saved, _, report = publish(memory, new, rows)
    channel = saved["body_battery"]
    assert report["battery_curve_check"] == {
        "ambiguous_instants": 3,
        "status": "observed",
    }
    assert channel["source_composition"]["conflicting_source_timestamps"] == 3
    assert channel["source_composition"]["duplicate_source_points"] == 1
    assert channel["source_composition"]["retained_valid_points"] == 4
    assert channel["source_composition"]["replaced_valid_points"] == 2
    assert "source_completeness_unknown" in channel["quality_flags"]
    assert [p["value"] for p in channel["readings"]] == [
        91,
        *[v for _, v in SIX[1:-1]],
        0,
    ]
    assert [p["source_provider"] for p in channel["readings"]] == [
        new,
        old,
        old,
        old,
        old,
        new,
    ]
    for p in channel["readings"][1:-1]:
        assert p["source_revision"] == prior["body_battery"]["source_sha256"]
    same, _, report = publish(memory, new, rows)
    assert saved == same and report["put_attempts"] == 0
    corrected, _, _ = publish(memory, new, [[b, 77]])
    measure = corrected["body_battery"]["readings"][1]
    assert (measure["value"], measure["source_provider"]) == (77, new)
    assert measure["source_revision"] == corrected["body_battery"]["source_sha256"]
    assert measure["source_revision"] != channel["source_sha256"]


def test_sparse_to_dense_to_sparse(memory):
    a, _, _ = publish(memory, "connect", SIX)
    b, _, _ = publish(memory, "personal", DENSE)
    c, _, _ = publish(memory, "connect", SIX)
    assert [len(s["body_battery"]["readings"]) for s in (a, b, c)] == [6, 288, 288]
    assert [s["body_battery"]["latest_curve_provider"] for s in (a, b, c)] == [
        "connect",
        "personal",
        "connect",
    ]
    for p in c["body_battery"]["readings"]:
        origin = "connect" if (p["timestamp"] - T) % (48 * 300000) == 0 else "personal"
        assert p["source_provider"] == origin
        assert p["source_sampling"] == (
            "interval_extrema" if origin == "personal" else "resolution_unverified"
        )
    assert all(a[k] == b[k] == c[k] for k in ("heart_rate", "stress"))


def test_unmarked_legacy_revision_survives_without_inventing_provider(memory):
    a, _, _ = publish(memory, "connect", SIX, selected=False)
    b, _, _ = publish(memory, "personal", [[T, 9], [T, None], [T + 300000, 74]])
    old = a["body_battery"]["readings"][0]
    p = b["body_battery"]["readings"][0]
    assert p["source_revision"] == old["source_revision"] and p["value"] == old["value"]
    assert p["source_provider"] == "unknown"


@pytest.mark.parametrize("values", [None, [], [[T, None], [T, 79]], [[T, 2], [T, 3]]])
def test_no_fallback_and_no_false_zero(memory, values):
    channels, summary, _ = publish(memory, "personal", values)
    assert set(channels) == {"heart_rate", "stress"}
    assert summary[0]["Body Battery Charged"] == 18


def choose(out, rows, **options):
    kwargs = {
        "provider": "personal",
        "connect_identity": ACCOUNT,
        "selected_identity": ACCOUNT,
        "timezone": "Europe/Oslo",
    }
    out.select_battery_curve(DAY, rows, **{**kwargs, **options})


@pytest.mark.parametrize(
    "options",
    [
        {"selected_identity": "other"},
        {"connect_identity": ""},
        {"provider": "connect"},
        {"timezone": "UTC"},
        {"provider": "auto"},
    ],
)
def test_unbound_curve(memory, options):
    with pytest.raises(ValueError):
        choose(DailySignalCollector(None), personal(SIX), **options)
    assert not memory[0].objects


@pytest.mark.parametrize(
    "changes",
    [
        {"calendarDate": "2025-08-31"},
        {FIELD: None},
        {"unit": "bpm"},
        {"error": False},
        {"_slipstream_source": {}},
        {"bodyBatteryValueDescriptorDTOList": None},
        {FIELD: [[T, False]]},
        {FIELD: [[T, 101]]},
        {FIELD: [[T - 1, 5]]},
        {FIELD: [[T + 86400000, 5]]},
        {FIELD: [[T + 1, 10], [T, 99]]},
        {FIELD: [[T, 5, 6]]},
        {FIELD: [[T, 80]] * 10001},
    ],
)
def test_bad_envelope_stops_before_storage(changes):
    rows = personal(SIX)
    rows[0].update(changes)
    with pytest.raises(ValueError):
        choose(DailySignalCollector(None), rows)


def test_select_once_and_do_not_mutate_response(memory):
    from copy import deepcopy

    rows = personal(SIX)
    original = deepcopy(rows)
    store = R2Store(client=memory[0], bucket="synthetic-only")
    out = DailySignalCollector(store)
    choose(out, rows)
    assert rows == original
    with pytest.raises(ValueError):
        choose(out, rows)
    rows[0][FIELD][0][1] = 100
    out.publish(refresh_references=False)
    doc, _ = NativeNightReader(store).source("signals", DAY)
    assert doc["channels"]["body_battery"]["readings"][0]["value"] == 30
    assert ACCOUNT not in str(doc)


def test_concurrent_change_stops_before_overwrite(memory, monkeypatch):
    from pipeline.night_baseline_refresh import BaselineRefreshStop

    storage = memory[0]
    publish(memory, "connect", SIX)
    previous = storage.objects[KEY].copy()
    publish(memory, "connect", [[T, 62]])
    newer = storage.objects[KEY].copy()
    storage.objects[KEY] = previous
    storage.reset()
    read = storage.get_object

    def race(**kwargs):
        result = read(**kwargs)
        if kwargs["Key"] == KEY:
            storage.objects[KEY] = newer
        return result

    monkeypatch.setattr(storage, "get_object", race)
    with pytest.raises(BaselineRefreshStop, match="Canonical source changed"):
        publish(memory, "personal", DENSE)
    assert storage.objects[KEY] == newer and KEY not in storage.writes


def test_bad_original_time_unit_rejected_before_storage():
    rows = personal(SIX)
    rows[0]["_slipstream_source"]["value_descriptors"] = [
        {
            "bodyBatteryValueDescriptorKey": "timestamp",
            "bodyBatteryValueDescriptorIndex": 0,
            "unit": "s",
        },
        {
            "bodyBatteryValueDescriptorKey": "bodyBatteryLevel",
            "bodyBatteryValueDescriptorIndex": 1,
            "unit": "points",
        },
    ]
    with pytest.raises(ValueError):
        choose(DailySignalCollector(None), rows)


def test_other_date_is_not_routed(memory):
    store = R2Store(client=memory[0], bucket="synthetic-only")
    out = DailySignalCollector(store)
    choose(out, personal(DENSE))
    earlier = "2026-09-29"
    out.collect(earlier, "body_battery", {"date": earlier, FIELD: [[T - 300000, 22]]})
    out.publish(refresh_references=False)
    doc, _ = NativeNightReader(store).source("signals", earlier)
    channel = doc["channels"]["body_battery"]
    assert [p["value"] for p in channel["readings"]] == [22]
    assert "latest_curve_provider" not in channel


def test_oversized_combination_keeps_data(memory):
    from pipeline.r2_store import R2ReadBoundaryError

    publish(memory, "connect", SIX)
    storage = memory[0]
    before = storage.objects[KEY]["Body"]
    storage.reset()
    with pytest.raises(R2ReadBoundaryError):
        publish(memory, "personal", [[T + i, 51] for i in range(1, 10001)])
    assert storage.objects[KEY]["Body"] == before and KEY not in storage.writes


def test_rollback_cannot_overwrite_simultaneous_battery_correction(memory, monkeypatch):
    from pipeline.night_baseline_refresh import BaselineRefreshStop

    storage, client = memory
    publish(memory, "personal", SIX)
    previous = storage.objects[KEY].copy()
    publish(memory, "personal", [[T, 62]])
    newer = storage.objects[KEY].copy()
    storage.objects[KEY] = previous
    storage.reset()
    client.get_heart_rates = lambda day: {
        "calendarDate": day,
        "heartRateValues": [[T, 68]],
    }
    read = storage.get_object

    def race(**kwargs):
        result = read(**kwargs)
        if kwargs["Key"] == KEY:
            storage.objects[KEY] = newer
        return result

    monkeypatch.setattr(storage, "get_object", race)
    with pytest.raises(BaselineRefreshStop, match="Canonical source changed"):
        publish(memory, "connect", SIX, selected=False)
    assert storage.objects[KEY] == newer and KEY not in storage.writes


@pytest.mark.parametrize("predecessor", ["absent", "unmarked"])
def test_first_personal_commit_survives_stale_ordinary_writer(memory, monkeypatch, predecessor):
    from copy import deepcopy

    from pipeline.night_baseline_refresh import QUEUE_KEY, BaselineRefreshStop

    storage, client = memory
    if predecessor == "unmarked":
        old, _, _ = publish(memory, "connect", SIX, selected=False)
        assert "latest_curve_provider" not in old["body_battery"]
    else:
        assert KEY not in storage.objects
    storage.reset()
    read = storage.get_object
    committed = {}
    # The ordinary collector captures a different valid pulse first.
    client.get_heart_rates = lambda day: {"calendarDate": day, "heartRateValues": [[T, 68]]}

    def race(**kwargs):
        if kwargs["Key"] != KEY:
            return read(**kwargs)
        monkeypatch.setattr(storage, "get_object", read)
        assert (KEY in storage.objects) == (predecessor == "unmarked")
        try:
            return read(**kwargs)
        finally:
            # Keep either the initial 404 or the initial object's response in flight.
            client.get_heart_rates = lambda day: {"calendarDate": day, "heartRateValues": [[T, 69]]}
            fresh, _, report = publish(memory, "personal", DENSE)
            assert report["objects_written"] == 1
            assert len(fresh["body_battery"]["readings"]) == 288
            assert fresh["body_battery"]["latest_curve_provider"] == "personal"
            assert fresh["heart_rate"]["readings"][0]["value"] == 69
            assert KEY in storage.writes and QUEUE_KEY in storage.writes
            committed.update(deepcopy(storage.objects))
            storage.reset()

    monkeypatch.setattr(storage, "get_object", race)
    with pytest.raises(BaselineRefreshStop, match="Canonical source changed before publication"):
        publish(memory, "connect", [[T, 41]], selected=False)
    assert committed and not storage.writes
    assert storage.objects[KEY] == committed[KEY]
    assert storage.objects[QUEUE_KEY] == committed[QUEUE_KEY]
    assert storage.objects == committed
    doc, _ = NativeNightReader(R2Store(client=storage, bucket="synthetic-only")).source(
        "signals", DAY
    )
    assert len(doc["channels"]["body_battery"]["readings"]) == 288
    assert doc["channels"]["heart_rate"]["readings"][0]["value"] == 69
