"""Real morning receipt entry and source checkpoints; synthetic producer statuses.

The v1 full producer tests remain authoritative for product bytes and budgets.
These cases isolate the public child-result boundary without rerunning cold365.
"""
import copy
import json
from datetime import UTC, datetime

import pytest
from test_fresh_night_bulk_followup import qualify
from test_history_baseline_integration import sdk_store
from test_recent_night_production import DAY, NightServer, clock

from pipeline import actions_receipt, refresh
from pipeline.night_baseline_refresh import QUEUE_KEY


@pytest.fixture
def morning(monkeypatch, tmp_path):
    clock(monkeypatch)
    for name, value in {'GITHUB_EVENT_NAME': 'schedule', 'REFRESH_EVENT': 'schedule',
                        'ACTIONS_CRON_EXPRESSION': '0 8 * * 1-5', 'GITHUB_RUN_ID': '800',
                        'GITHUB_RUN_ATTEMPT': '1', 'GITHUB_SHA': 'a' * 40}.items():
        monkeypatch.setenv(name, value)
    server = NightServer()
    store = sdk_store(server)
    source = qualify(store, DAY, datetime(2026, 9, 30, 7, tzinfo=UTC))
    original_calls = list(source.calls)
    checkpoints = {key: value for key, value in server.objects.items() if key.startswith((
        'health/sleep/', 'health/hrv/', 'health/signals/', 'refresh/checks/v1/health/',
        'refresh/checks/v1/night/'))}
    queue = server.objects[QUEUE_KEY]
    current = {'status': 'complete', 'windows': [7, 28, 30, 90, 365],
               'selected_remaining': 0, 'producer_publication_complete': True,
               'wholeDataVerified': False, 'products_written': 10,
               'coverage': {'coverage_complete': True}}
    # Public producer-result seams: the actual parent routing and status logic
    # execute, while expensive byte/publication paths reuse the frozen v1 proof.
    monkeypatch.setattr('pipeline.fresh_night_references.refresh_current_night',
                        lambda *args, **kwargs: copy.deepcopy(current))
    def unexpected_history(*args, **kwargs):
        pytest.fail('The morning job must leave the historical calendar queue to the separate operation')

    monkeypatch.setattr('pipeline.night_baseline_refresh.refresh_pending', unexpected_history)
    actual_main = refresh.main
    observed = []

    def forbidden_login():
        pytest.fail('Acknowledged current source must be reused')

    def entry():
        result = actual_main(store_factory=lambda: sdk_store(server), login=forbidden_login)
        observed.append(result)
        return result

    monkeypatch.setattr(refresh, 'main', entry)

    def invoke(coverage_complete):
        current['coverage']['coverage_complete'] = coverage_complete
        path = tmp_path / f'receipt-{len(observed)}.json'
        assert actions_receipt.main(['--workflow', 'refresh.yml', '--receipt', str(path), '--',
                                     '--workflow', '--diagnostics-file', str(tmp_path / 'diagnostics.json')]) == 0
        report = observed[-1]
        receipt = json.loads(path.read_bytes())
        baseline = report['stages'][0]['baseline_refresh']
        assert baseline['selected_remaining'] == 0
        assert baseline['producer_publication_complete'] is True
        assert baseline['status'] == 'complete'
        assert baseline['coverage'] == current['coverage']
        assert baseline['calendar_refresh'] == {'status': 'not_run', 'reason': 'separate_history'}
        assert server.objects[QUEUE_KEY] == queue
        assert source.calls == original_calls
        assert all(server.objects[key] == value for key, value in checkpoints.items())
        return report, receipt

    return invoke


@pytest.mark.parametrize('coverage_complete,expected', [
    (False, 'partial'),
    (True, 'complete'),
])
def test_current_coverage_controls_parent_and_receipt(morning, coverage_complete, expected):
    report, receipt = morning(coverage_complete)
    assert report['status'] == expected
    assert receipt['data_outcome'] == expected
    assert receipt['native_exit'] == 0 and receipt['command_outcome'] == 'success'


def test_morning_resume_keeps_acknowledged_sources_and_never_drains_calendar(morning):
    first, receipt = morning(False)
    assert first['status'] == receipt['data_outcome'] == 'partial'
    second, receipt = morning(True)
    assert second['status'] == receipt['data_outcome'] == 'complete'
