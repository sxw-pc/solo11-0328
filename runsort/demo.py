"""Repeatable museum transfer fixture and a lost-receipt rehearsal."""
import json
from pathlib import Path

from .journal import apply
from .service import HANDLERS, observed

FIXTURE = Path(__file__).resolve().parents[1] / 'fixtures' / 'transfer.json'


def demo(db):
    fixture = json.loads(FIXTURE.read_text(encoding='utf-8-sig'))
    dataset = fixture['dataset']
    outcomes = []

    def action(name, operation, status, **data):
        result = apply(db, HANDLERS, {'id': f'demo-{name}', 'action': operation, 'input': data})
        observed(result, status)
        outcomes.append({'case': name, **result})
        return result

    action('declare', 'create-dataset', 'dataset_created', **fixture['declaration'])
    for run, rows in fixture['runs'].items():
        action(f'import-{run}', 'add-run', 'run_ingested', dataset=dataset, run=run, rows=rows)
    sealed = action('seal', 'seal-dataset', 'dataset_sealed', dataset=dataset)['seal']
    lineage = {'plan': 'transfer-sort', 'dataset': dataset, 'seal': sealed}
    runs = list(fixture['runs'])
    action('bad-plan', 'check-plan', 'plan_coverage_mismatch', runs=runs[:-1], **lineage)
    action('plan', 'check-plan', 'plan_checked', runs=runs, **lineage)
    action('full-permit', 'grant-full', 'edition_authorized', permit='archive-register',
           dataset=dataset, worker='intake-desk', issuer='records-office')
    action('sample-permit', 'grant-sample', 'edition_authorized', permit='weekly-sample',
           dataset=dataset, worker='intake-desk', issuer='digest-editor', stride=3, phase=0)
    for job, permit, capacity, expected_count in [('archive', 'archive-register', 65, 8),
                                                  ('bulletin', 'weekly-sample', 900, 3)]:
        owner = {'job': job, 'worker': 'intake-desk'}
        action(f'{job}-start', 'start-merge', 'merge_started', plan='transfer-sort',
               permit=permit, reservation=capacity, **owner)
        if job == 'archive':
            action('no-room', 'merge-step', 'spill_blocked', limit=2, **owner)
            action('increase-room', 'reserve', 'reservation_changed', reservation=1200, **owner)
        action(f'{job}-part', 'merge-step', 'merge_advanced', limit=3, **owner)
        action(f'{job}-early', 'publish-edition', 'merge_not_ready', **owner)
        action(f'{job}-rest', 'merge-step', 'merge_ready', limit=20, **owner)
        result = action(f'{job}-manifest', 'publish-edition', 'edition_published', **owner)
        if result['manifest']['output_rows'] != expected_count:
            raise RuntimeError('transfer edition has an unexpected number of visible records')
        action(f'{job}-recovery', 'publish-edition', 'edition_recovered', **owner)
    return outcomes
