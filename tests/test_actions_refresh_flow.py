"""Scheduled refresh entry, real bounded engines, synthetic SDK/source boundaries."""
import gzip
import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pytest
from garmin_fit_sdk import Encoder
from garminconnect.exceptions import GarminConnectNotFoundError
from history_storage_fixture import BUCKET
from test_history_baseline_integration import sdk_store
from test_recent_night_production import DAY, Garmin, GeneralGarmin, NightServer, clock

from pipeline import actions_receipt, health_index_reconcile, refresh
from pipeline.actions_receipt_schema import configured_schedules, validate_receipt
from pipeline.coach_backfill import run_one
from pipeline.granular import decode_fit, gzip_json, normalize_endurance_session
from pipeline.health_sync import store_day


def run_receipted_refresh(monkeypatch, tmp_path, event, cron, server, source):
    receipt = tmp_path / 'receipt.json'
    diagnostics = tmp_path / 'diagnostics.json'
    entry = refresh.main
    monkeypatch.setenv('GITHUB_RUN_ATTEMPT', '1')
    monkeypatch.setenv('GITHUB_SHA', 'a' * 40)
    with monkeypatch.context() as test:
        test.setattr(refresh, 'main', lambda: entry(store_factory=lambda: sdk_store(server), login=lambda: source))
        assert actions_receipt.main(['--workflow', 'refresh.yml', '--receipt', str(receipt), '--',
            '--workflow', '--data-dir', str(tmp_path / 'data'), '--diagnostics-file', str(diagnostics)]) == 0
    data = validate_receipt(json.loads(receipt.read_bytes()))
    assert data['event'] == event and data['context_status'] == 'valid'
    assert data['cron_expression'] == (cron or None)
    assert data['cron_timezone'] == ('Europe/Oslo' if cron else None)
    assert data['trigger_provenance'] == 'unavailable' and data['scheduled_for'] is None
    return json.loads(diagnostics.read_bytes())


def test_receipt_registry_exposes_current_oslo_routes_and_retains_legacy_reads():
    assert configured_schedules('refresh.yml') == (
        {'cron_expression':'15 3 * * *', 'timezone':'Europe/Oslo'},
        {'cron_expression':'0 8 * * 1-5', 'timezone':'Europe/Oslo'},
        {'cron_expression':'0 10 * * 0,6', 'timezone':'Europe/Oslo'},
    )
    assert configured_schedules('activity-refresh.yml') == (
        {'cron_expression':'0 12,18 * * *', 'timezone':'Europe/Oslo'},
    )
    value = json.loads((Path(__file__).parent / 'fixtures/actions_run/receipt.json').read_bytes())
    value.update(schema_version=2, workflow='activity-refresh.yml',
                 cron_expression='15 23 * * *', cron_timezone='UTC')
    assert validate_receipt(value) == value


@pytest.mark.parametrize('coach,expected', [('ready', 'complete'), ('no_effective_profile', 'partial')])
def test_activity_receipt_does_not_claim_pending_coach_complete(monkeypatch, tmp_path, coach, expected):
    from pipeline import actions_receipt, activity_refresh

    monkeypatch.setattr(activity_refresh, 'run', lambda **kwargs: {
        'schema_version':1, 'activities_checked':1, 'by_status':{'refreshed':1},
        'activities':[{'id':'synthetic-private-id', 'status':'refreshed', 'coach_status':coach}]})
    monkeypatch.setenv('GITHUB_EVENT_NAME', 'schedule')
    path = tmp_path / 'receipt.json'
    assert actions_receipt.main(['--workflow', 'activity-refresh.yml', '--receipt', str(path), '--']) == 0
    value = json.loads(path.read_bytes())
    assert value['data_outcome'] == expected
    assert 'synthetic-private-id' not in path.read_text()


def test_morning_pending_night_needs_no_summary_or_activity_history(monkeypatch, tmp_path):
    clock(monkeypatch)
    monkeypatch.setenv('GITHUB_EVENT_NAME', 'schedule')
    source = Garmin()
    source.responses['sleep', DAY]['dailySleepDTO']['sleepTimeSeconds'] = 0
    source.responses['hrv', DAY]['hrvReadings'] = []
    server = NightServer()
    old = b'synthetic old preserved data'
    server.objects['synthetic-history'] = (old, 'old-revision')
    report = refresh.run(refresh.RefreshRequest(scheduled=True), data_dir=tmp_path / 'data',
        store_factory=lambda: sdk_store(server), login=lambda: source,
        workflow_context={'REFRESH_EVENT':'schedule', 'ACTIONS_CRON_EXPRESSION':'0 8 * * 1-5'})
    assert [row['stage'] for row in report['stages']] == ['latest_night', 'health_indexes']
    assert report['status'] == 'partial'
    assert source.calls == [['sleep', DAY], ['hrv', DAY]]
    assert server.objects['synthetic-history'][0] == old
    assert not (tmp_path / 'data').exists()


def test_morning_pair_of_invalid_responses_reports_partial_without_source_proof(monkeypatch, tmp_path, capsys):
    clock(monkeypatch)
    for key, value in {'GITHUB_EVENT_NAME':'schedule', 'REFRESH_EVENT':'schedule',
                       'ACTIONS_CRON_EXPRESSION':'0 8 * * 1-5', 'GITHUB_RUN_ID':'504',
                       'GITHUB_RUN_ATTEMPT':'1', 'GITHUB_SHA':'a' * 40}.items():
        monkeypatch.setenv(key, value)
    server, source = NightServer(), Garmin()
    store = sdk_store(server)
    store_day(store, 'sleep', DAY, source.get_sleep_data(DAY))
    store_day(store, 'hrv', DAY, source.get_hrv_data(DAY))
    source.calls.clear()
    source.responses['sleep', DAY] = {}
    source.responses['hrv', DAY] = {}
    monkeypatch.setattr(health_index_reconcile, 'datetime', refresh.datetime)
    # Start with the weekly checkpoint and the normal recent monthly indexes.
    health_index_reconcile.run(store=store)
    health_index_reconcile.run(store=store)
    previous = dict(server.objects)
    server.puts.clear()
    capsys.readouterr()

    receipt_path = tmp_path / 'receipt.json'
    diagnostics = tmp_path / 'diagnostics.json'
    entry = refresh.main
    with monkeypatch.context() as test:
        test.setattr(refresh, 'main', lambda: entry(store_factory=lambda: sdk_store(server), login=lambda: source))
        assert actions_receipt.main(['--workflow', 'refresh.yml', '--receipt', str(receipt_path), '--',
            '--workflow', '--data-dir', str(tmp_path / 'data'), '--diagnostics-file', str(diagnostics)]) == 0

    report = json.loads(diagnostics.read_bytes())
    assert report['status'] == 'partial'
    assert report['source_checks'] == [
        {'scope':stream, 'checked':False, 'checked_at':None, 'outcome':'failed'} for stream in ('sleep', 'hrv')
    ]
    assert report['health_validation_rejections'] == [
        {'stream':stream, 'date':DAY, 'category':'invalid_response'} for stream in ('sleep', 'hrv')
    ]
    latest_night = report['stages'][0]
    assert latest_night['stage'] == 'latest_night' and latest_night['status'] == 'partial'
    assert latest_night['baseline_refresh']['selected_remaining'] == 10
    receipt = validate_receipt(json.loads(receipt_path.read_bytes()))
    assert receipt['native_exit'] == 0 and receipt['data_outcome'] == 'partial'
    assert source.calls == [['sleep', DAY], ['hrv', DAY]]
    assert server.objects == previous and server.puts == []
    assert report['diagnostics_persistence_skipped'] is True
    assert 'health_validation_rejections' not in capsys.readouterr().out


def test_actual_workflow_entry_morning_publishes_current_references_and_reuses_checks(monkeypatch, tmp_path):
    clock(monkeypatch)
    monkeypatch.setenv('GITHUB_EVENT_NAME', 'schedule')
    monkeypatch.setenv('REFRESH_EVENT', 'schedule')
    monkeypatch.setenv('ACTIONS_CRON_EXPRESSION', '0 8 * * 1-5')
    monkeypatch.setenv('GITHUB_RUN_ID', '500')
    monkeypatch.setattr(sys, 'argv', ['refresh', '--workflow', '--data-dir', str(tmp_path / 'data'),
                                    '--diagnostics-file', str(tmp_path / 'diagnostics.json')])
    server, source = NightServer(), Garmin()
    result = refresh.main(store_factory=lambda: sdk_store(server), login=lambda: source)
    assert result['status'] == 'complete'
    reference = result['stages'][0]['baseline_refresh']
    assert reference['windows'] == [7, 28, 30, 90, 365]
    assert reference['selected_remaining'] == 0 and reference['producer_publication_complete']
    assert reference['wholeDataVerified'] is False
    assert reference['calendar_refresh'] == {'status': 'not_run', 'reason': 'separate_history'}
    assert not (tmp_path / 'data').exists()
    original = list(source.calls)
    again = refresh.main(store_factory=lambda: sdk_store(server), login=lambda: source)
    assert again['status'] == 'complete'
    assert source.calls == original
    assert json.loads((tmp_path / 'diagnostics.json').read_bytes()) == again


@pytest.mark.parametrize('failure', ['auth', 'schema', 'transport', 'wrong_date_pair', 'mixed_pair'])
def test_morning_source_failures_remain_failed_commands(monkeypatch, tmp_path, failure):
    from garminconnect import GarminConnectAuthenticationError

    clock(monkeypatch)
    for key, value in {'GITHUB_EVENT_NAME':'schedule', 'REFRESH_EVENT':'schedule',
                       'ACTIONS_CRON_EXPRESSION':'0 10 * * 0,6', 'GITHUB_RUN_ID':'501'}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(sys, 'argv', ['refresh', '--workflow', '--diagnostics-file', str(tmp_path / 'failed.json')])

    class Broken(Garmin):
        def get_sleep_data(self, day):
            if failure == 'auth':
                raise GarminConnectAuthenticationError('synthetic provider text')
            if failure == 'transport':
                raise TimeoutError('synthetic provider text')
            if failure == 'wrong_date_pair':
                return {'dailySleepDTO':{'calendarDate':'2026-09-29', 'sleepTimeSeconds':0}}
            return {'unknown-schema': True}

        def get_hrv_data(self, day):
            if failure in {'wrong_date_pair', 'mixed_pair'}:
                return {'hrvSummary':{'calendarDate':'2026-09-29'}, 'hrvReadings':[]}
            return super().get_hrv_data(day)

    server, source = NightServer(), Broken()
    with pytest.raises(SystemExit) as error:
        refresh.main(store_factory=lambda: sdk_store(server), login=lambda: source)
    assert error.value.code == 1
    report = json.loads((tmp_path / 'failed.json').read_bytes())
    assert report['status'] == 'failed'
    assert report['stages'][0]['status'] == 'failed'
    assert 'synthetic provider text' not in (tmp_path / 'failed.json').read_text()


def test_morning_interrupt_after_source_checkpoints_resumes_without_source_replay(monkeypatch, tmp_path):
    clock(monkeypatch)
    for key, value in {'GITHUB_EVENT_NAME':'schedule', 'REFRESH_EVENT':'schedule',
                       'ACTIONS_CRON_EXPRESSION':'0 8 * * 1-5', 'GITHUB_RUN_ID':'502'}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(sys, 'argv', ['refresh', '--workflow', '--diagnostics-file', str(tmp_path / 'resume.json')])
    night_key = f'refresh/checks/v1/night/{DAY}.json'

    class InterruptedRead(NightServer):
        interrupt = True

        def send(self, request):
            key = unquote(urlsplit(request.url).path).removeprefix('/' + BUCKET + '/')
            stored = self.objects.get(night_key)
            if self.interrupt and request.method == 'GET' and key == night_key and stored:
                proof = json.loads(stored[0])
                if proof.get('status') == 'stored' and all(
                    f'refresh/checks/v1/health/signals/{day}.json' in self.objects
                    for day in ('2026-09-29', DAY)
                ):
                    self.interrupt = False
                    raise KeyboardInterrupt()
            return super().send(request)

    server, source = InterruptedRead(), Garmin()
    with pytest.raises(SystemExit) as interrupted:
        refresh.main(store_factory=lambda: sdk_store(server), login=lambda: source)
    assert interrupted.value.code == 130
    calls = list(source.calls)
    acknowledged = {key: value for key, value in server.objects.items()
                    if key.startswith(('health/sleep/', 'health/hrv/', 'health/signals/', 'refresh/checks/v1/health/'))}
    assert acknowledged and not server.interrupt
    result = refresh.main(store_factory=lambda: sdk_store(server), login=lambda: source)
    assert source.calls == calls
    assert all(server.objects[key] == value for key, value in acknowledged.items())
    assert result['status'] == 'complete'
    assert result['stages'][0]['baseline_refresh']['selected_remaining'] == 0


def test_actual_night_entry_stores_sources_and_defers_reference_products(monkeypatch, tmp_path):
    clock(monkeypatch)
    for key, value in {'GITHUB_EVENT_NAME':'schedule', 'REFRESH_EVENT':'schedule',
                       'ACTIONS_CRON_EXPRESSION':'15 3 * * *', 'GITHUB_RUN_ID':'503',
                       'TRAINING_READINESS_ENABLED':'false'}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(sys, 'argv', ['refresh', '--workflow', '--data-dir', str(tmp_path / 'data'),
                                    '--diagnostics-file', str(tmp_path / 'night.json')])
    server, source = NightServer(), GeneralGarmin()
    result = refresh.main(store_factory=lambda: sdk_store(server), login=lambda: source)
    assert [row['stage'] for row in result['stages']] == [
        'restore_summaries', 'refresh_summaries', 'recent_health', 'recent_body',
        'night_reference_corrections', 'night_running_activities', 'health_indexes']
    assert (tmp_path / 'data/activities.csv').exists()
    assert (tmp_path / 'data/health_daily.csv').exists()
    assert not any(key.startswith('backfill/') for key in server.objects)
    assert result['stages'][2]['baseline_refresh'] == {'status': 'not_run', 'reason': 'separate_morning'}
    assert not any(key.startswith('health/night-products/v1/baseline/') for key in server.objects)
    assert f'refresh/checks/v1/health/signals/{DAY}.json' in server.objects
    assert f'refresh/checks/v1/night/{DAY}.json' in server.objects
    for stream in ('activities', 'health'):
        assert f'refresh/checks/v1/summary/{stream}/reconciliation.json' in server.objects


def test_actual_scheduled_night_completes_a_late_run_without_replacing_its_fit(monkeypatch, tmp_path, capsys):
    clock(monkeypatch)
    monkeypatch.setattr('pipeline.sources.garmin_health.time.sleep', lambda _: None)
    for key, value in {'GITHUB_EVENT_NAME': 'schedule', 'REFRESH_EVENT': 'schedule',
                       'ACTIONS_CRON_EXPRESSION': '15 3 * * *', 'REFRESH_SCHEDULED_MODE': '',
                       'GITHUB_RUN_ID': '506', 'TRAINING_READINESS_ENABLED': 'false'}.items():
        monkeypatch.setenv(key, value)

    def workout(activity_id, sport, day):
        return {"activityId": activity_id, "activityName": "Synthetic session",
                "activityType": {"typeKey": sport}, "startTimeGMT": day + " 20:00:00",
                "startTimeLocal": day + " 22:00:00", "movingDuration": 1800, "distance": 5000}

    late = workout(42, "running", "2026-09-29")
    finished = workout(43, "running", "2026-09-29")
    ride = workout(44, "cycling", "2026-09-29")
    old = workout(45, "running", "2026-09-25")
    ready_files = workout(46, "running", "2026-09-29")
    corrected = workout(47, "running", "2026-09-29")
    tcx = (b'<TrainingCenterDatabase><Activities><Activity Sport="Running">'
           b'<Id>2026-09-29T20:00:00Z</Id><Lap StartTime="2026-09-29T20:00:00Z">'
           b'<TotalTimeSeconds>1800</TotalTimeSeconds><DistanceMeters>5000</DistanceMeters>'
           b'<Track><Trackpoint><Time>2026-09-29T20:00:00Z</Time><DistanceMeters>0</DistanceMeters>'
           b'</Trackpoint><Trackpoint><Time>2026-09-29T20:30:00Z</Time><DistanceMeters>5000</DistanceMeters>'
           b'</Trackpoint></Track></Lap></Activity></Activities></TrainingCenterDatabase>')

    class AfterEveningSync(GeneralGarmin):
        downloads = []
        details = []
        response = "not_found"
        include_corrected = False

        def connectapi(self, path, params=None):
            if path == self.garmin_connect_activities:
                rows = [late, finished, ride, old, ready_files]
                if self.include_corrected:
                    rows.append(corrected)
                start = int(params["start"])
                return rows[start:start + int(params["limit"])]
            return super().connectapi(path, params)

        def get_activity(self, activity_id):
            self.details.append(activity_id)
            if activity_id == "47":
                return {**corrected, "activityType": {"typeKey": "yoga"}}
            assert activity_id == "42"
            return late

        def download_activity(self, activity_id, *, dl_fmt):
            self.downloads.append((str(activity_id), dl_fmt.name))
            assert self.downloads[-1] == ("42", "TCX")
            if self.response == "not_found":
                raise GarminConnectNotFoundError("Synthetic TCX not published yet")
            if self.response == "invalid":
                return bytes.fromhex("1f8b0800000000000000ffffff0000000000000000")
            return tcx

    server, source = NightServer(), AfterEveningSync()
    store = sdk_store(server)
    encoder = Encoder()
    encoder.write_mesg({"mesg_num": 18, "start_time": datetime(2026, 9, 29, 20, tzinfo=UTC),
                        "timestamp": datetime(2026, 9, 29, 20, 30, tzinfo=UTC), "sport": "running"})
    fit_key = "activities/2026/42/activity.fit"
    fit = bytes(encoder.close())
    store.put(fit_key, fit, "application/octet-stream")
    original = server.objects[fit_key]
    store.put("coach/profiles/v1/2026-01-01/test.json", json.dumps({
        "profile_id": "test", "effective_from": "2026-01-01",
        "zones": [{"label": "test", "min_bpm": 100, "max_bpm": 150}],
    }).encode(), "application/json")
    prefix = "activities/2026/43"
    finished_selection = f"{prefix}/coach-input/v1/latest-ready.json"
    awaiting_coach = "activities/2026/46"
    for stored_prefix, dto in ((prefix, finished), (awaiting_coach, ready_files)):
        for name, body in {
            "activity.fit": fit, "activity.tcx": tcx,
            "activity.v1.json": gzip_json(decode_fit(fit, activity=dto)),
            "activity.endurance.v1.json": gzip_json(normalize_endurance_session(dto, tcx)),
        }.items():
            store.put(f"{stored_prefix}/{name}", body, "application/octet-stream")
    run_one(activity={"id": "43", "date": "2026-09-29", "name": "Synthetic session",
                      "type": "running", "moving_seconds": 1800}, store=store)
    finished_analysis = json.loads(server.objects[finished_selection][0])["analysis_key"]
    server.puts.clear()

    report = run_receipted_refresh(monkeypatch, tmp_path, 'schedule', '15 3 * * *', server, source)

    assert report["status"] == "partial"
    assert report['stages'][-1]['stage'] == 'health_indexes'
    assert f'{fit_key.removesuffix("activity.fit")}activity.tcx' not in server.objects
    assert server.objects[fit_key] == original
    assert fit_key not in server.puts
    recovered = json.loads(server.objects[f'{awaiting_coach}/coach-input/v1/latest-ready.json'][0])
    assert recovered["analysis_key"] in server.objects

    source.response = "invalid"
    monkeypatch.setenv('GITHUB_RUN_ID', '507')
    report = run_receipted_refresh(monkeypatch, tmp_path, 'schedule', '15 3 * * *', server, source)
    assert report["status"] == "partial"
    assert 'activities/2026/42/activity.tcx' not in server.objects

    source.response = "ready"
    monkeypatch.setenv('GITHUB_RUN_ID', '508')
    report = run_receipted_refresh(monkeypatch, tmp_path, 'schedule', '15 3 * * *', server, source)
    assert source.downloads == [("42", "TCX")] * 3
    assert source.details == ["42"] * 3
    assert server.objects[fit_key] == original
    assert fit_key not in server.puts
    assert not any(key.startswith(f"{prefix}/") for key in server.puts)
    selected = json.loads(server.objects['activities/2026/42/coach-input/v1/latest-ready.json'][0])
    assert selected["analysis_key"] in server.objects
    assert report['stages'][-1]['stage'] == 'health_indexes'

    monkeypatch.setenv('GITHUB_RUN_ID', '509')
    warm = run_receipted_refresh(monkeypatch, tmp_path, 'schedule', '15 3 * * *', server, source)
    assert next(row for row in warm['stages'] if row['stage'] == 'night_running_activities')["status"] == "complete"
    assert source.downloads == [("42", "TCX")] * 3
    assert source.details == ["42"] * 3

    # Broken existing analysis and an explicit source sport correction stay untouched.
    store.put(finished_analysis, gzip.compress(server.objects[finished_analysis][0]), "application/json")
    saved = (server.objects[finished_selection], server.objects[finished_analysis])
    server.puts.clear()
    capsys.readouterr()
    source.include_corrected = True
    monkeypatch.setenv('GITHUB_RUN_ID', '510')
    held = run_receipted_refresh(monkeypatch, tmp_path, 'schedule', '15 3 * * *', server, source)
    assert next(row for row in held['stages'] if row['stage'] == 'night_running_activities')["status"] == "partial"
    counts = next(json.loads(line) for line in capsys.readouterr().out.splitlines()
                  if line.startswith('{"kind": "night_running_refresh"'))
    assert counts["blocked_activity_count"] == 2
    assert source.details == ["42"] * 3 + ["47"]
    assert source.downloads == [("42", "TCX")] * 3
    assert (server.objects[finished_selection], server.objects[finished_analysis]) == saved
    assert not any(key.startswith((f"{prefix}/", "activities/2026/47/")) for key in server.puts)


@pytest.mark.parametrize('morning', [False, True])
def test_saturated_source_admission_preserves_the_historical_queue(monkeypatch, morning):
    from pipeline import night_baseline_refresh, night_followup, recent_health
    from pipeline.health_sync import store_day

    clock(monkeypatch)
    monkeypatch.setenv('GITHUB_EVENT_NAME', 'schedule')
    server, source = NightServer(), GeneralGarmin()
    store = sdk_store(server)
    previous = '2026-09-23'
    store_day(store, 'hrv', previous, source.get_hrv_data(previous))
    queue_key = night_baseline_refresh.QUEUE_KEY
    original = server.objects[queue_key]
    limit = len(json.loads(original[0])['pending'])
    assert limit >= 2
    monkeypatch.setattr(night_baseline_refresh, 'MAX_PENDING', limit)

    def forbidden(*args, **kwargs):
        pytest.fail('The full-queue admission must defer the separate historical refresh')

    monkeypatch.setattr(night_baseline_refresh, 'refresh_pending', forbidden)
    monkeypatch.setattr(source, 'get_sleep_data', forbidden)
    monkeypatch.setattr(source, 'get_hrv_data', forbidden)
    if morning:
        result = night_followup.run_morning(store=store, login=lambda: source)
        assert result['baseline_refresh']['status'] == 'bounded_pending'
        assert result['baseline_refresh']['selected_remaining'] == 10
    else:
        result = recent_health.run(days=1, store=store, garmin=source, night_references=True,
                                   source_only_night=True)
        assert result['baseline_refresh'] == {'status': 'not_run', 'reason': 'separate_morning'}
    assert result['status'] == 'partial'
    assert all(stream['days_checked'] == 0 and stream['days_deferred'] == 1
               for stream in result['streams'].values())
    assert server.objects[queue_key] == original
    assert not any(key.startswith('health/night-products/v1/baseline/') for key in server.objects)
