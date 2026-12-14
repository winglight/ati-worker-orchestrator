import copy

import pytest
from pydantic import ValidationError

from worker_orchestrator.contracts import TaskCompletion, TaskSpec
from worker_orchestrator.service import OrchestratorConflict, option_archive_completion


STUDY = 'a' * 64
SPEC = dict(upstreamService='strategy-studio', upstreamTaskRef='study', taskType='options.qqq_intraday_study.v1',
    inputArtifacts=[dict(artifactType='OPTION_STUDY_MANIFEST', contentHash=STUDY, storageUri=f'local-study:{STUDY}')],
    outputContract={'artifactType': 'OPTION_STUDY_RECEIPT'}, requiredCapabilities=['options.qqq.archive'],
    allowedLocations=['LOCAL'], allowedWorkerIds=['archive-worker'], imageTemplateId='research-image',
    command=['python3', '-m', 'ati_options.historical_ev.worker_job'])


@pytest.mark.parametrize('change', [
    {'allowedLocations': ['CLOUD']}, {'allowedWorkerIds': None}, {'environmentRefs': ['TOKEN']},
    {'command': ['python3', '-c', 'pass']}, {'taskType': 'generic'}, {'inputArtifacts': []},
])
def test_option_archive_rejects_placement_and_scope_changes(change):
    assert TaskSpec.model_validate(SPEC).allowed_worker_ids == {'archive-worker'}
    with pytest.raises(ValidationError):
        TaskSpec.model_validate(SPEC | change)


def test_only_the_same_studys_summary_leaves_the_archive_worker():
    spec = TaskSpec.model_validate(SPEC)
    payload = dict(leaseId='lease', succeeded=True, outputArtifacts=[dict(artifactType='OPTION_STUDY_RECEIPT',
        storageUri=f'local-study-result:{STUDY}', contentHash='b'*64)], metrics=dict(
        study_id=STUDY, research_only=True, planned_days=21, incomplete_days=1, closed_cycles=10, winning_cycles=4,
        avg_daily_net_cash=None, avg_daily_all_cost_cash=None, target_daily_net_cash='200', outcome_counts={'CLOSED': 10}))
    assert option_archive_completion(spec, TaskCompletion.model_validate(payload)).metrics['closed_cycles'] == 10
    replayed = copy.deepcopy(payload)
    replayed['metrics'].update(confirmation_status='REPLAYED', exit_timing_basis='MINUTE_INTERVAL_ONLY',
                               outcome_counts={'CLOSED': 10, 'ENTRY_QUOTES_UNOBSERVED': 1})
    assert option_archive_completion(spec, TaskCompletion.model_validate(replayed)).metrics == replayed['metrics']
    skipped = copy.deepcopy(payload)
    skipped['metrics'].update(confirmation_status='NOT_RUN_DEVELOPMENT_INSUFFICIENT', exit_timing_basis=None,
                              planned_days=0, incomplete_days=0, closed_cycles=0, winning_cycles=0, outcome_counts={})
    assert option_archive_completion(spec, TaskCompletion.model_validate(skipped)).metrics == skipped['metrics']
    skipped['metrics']['planned_days'] = 1
    with pytest.raises(OrchestratorConflict, match='local_option_study_receipt_invalid'):
        option_archive_completion(spec, TaskCompletion.model_validate(skipped))
    extra = copy.deepcopy(payload)
    extra['metrics']['raw_quote_rows'] = [{'bid': '1.22'}]
    with pytest.raises(OrchestratorConflict, match='local_option_study_receipt_invalid'):
        option_archive_completion(spec, TaskCompletion.model_validate(extra))
    failure = option_archive_completion(spec, TaskCompletion(leaseId='lease', succeeded=False, error={'stderr': 'private'}))
    assert failure.error == {'code': 'LOCAL_OPTION_STUDY_FAILED'}
