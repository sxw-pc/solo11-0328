from copy import deepcopy
import random

from .support import SortCase


class Contracts(SortCase):
    def test_run_order_and_seal_immutability(self):
        self.declare()
        self.assertEqual(self.run_rows('east', self.fixture['runs']['east'][::-1])['status'],
                         'run_out_of_order')
        first = self.run_rows('east')
        self.assertEqual(self.run_rows('east')['fingerprint'], first['fingerprint'])
        edited = deepcopy(self.fixture['runs']['east'])
        edited[0]['payload'] = 'changed accession'
        self.assertEqual(self.run_rows('east', edited)['status'], 'immutable_run_conflict')
        self.run_rows('old-vault')
        self.run_rows('north')
        seal = self.command('seal-dataset', dataset=self.source)['seal']
        self.assertEqual(self.command('seal-dataset', dataset=self.source)['seal'], seal)
        self.assertEqual(self.run_rows('late', [])['status'], 'dataset_already_sealed')
        self.assertEqual(self.plan(seal, runs=['east', 'east'])['status'], 'plan_repeated_run')
        self.assertEqual(self.plan('invented')['status'], 'plan_seal_mismatch')
        self.assertEqual(self.plan(seal, runs=['north', 'east', 'old-vault'])['status'], 'plan_checked')
        self.assert_replay()

    def test_empty_dataset_produces_empty_manifest_and_releases_budget(self):
        self.declare(count=0, capacity=0)
        sealed = self.command('seal-dataset', dataset=self.source)['seal']
        self.plan(sealed, runs=[])
        self.permit()
        self.assertEqual(self.start(reservation=0)['state'], 'ready')
        published = self.handle('publish-edition')['manifest']
        self.assertEqual((published['input_rows'], published['output_rows']), (0, 0))
        self.assertEqual(published['row_fingerprint'],
                         'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855')
        self.assert_replay()

    def test_sample_can_complete_with_no_emitted_rows(self):
        self.declare(count=1, capacity=0)
        self.run_rows('only', [{'key': 11, 'ordinal': 0, 'payload': 'covered but unsampled'}])
        self.plan(self.command('seal-dataset', dataset=self.source)['seal'], runs=['only'])
        self.permit('sample', phase=1)
        self.start(reservation=0)
        result = self.handle('merge-step', limit=1)
        self.assertEqual((result['visited'], result['kept'], result['charged']), (1, 0, 0))
        published = self.handle('publish-edition')['manifest']
        self.assertEqual((published['input_rows'], published['output_rows']), (1, 0))
        self.assert_replay()

    def test_command_receipt_exact_retry_does_not_repeat_or_adopt_work(self):
        self.plan(self.install())
        self.permit()
        self.start()
        action = {'job': 'work', 'worker': 'clerk', 'limit': 1}
        first = self.command('merge-step', 'step-id', **action)
        self.assertEqual(self.command('merge-step', 'step-id', **action), first)
        self.assertEqual(self.command('merge-step', 'step-id', **(action | {'limit': 2}))['status'],
                         'command_id_conflict')
        self.assertEqual(self.handle('merge-step', limit=1, worker='other')['status'], 'wrong_worker')
        self.assertEqual(self.table('merge_work')[0]['visited'], 1)
        self.assert_replay()

    def test_fragmented_runs_match_stable_sort_oracle_across_many_resumes(self):
        rng = random.Random(411)
        count = 127
        runs = {f'run-{i}': [] for i in range(6)}
        originals = []
        self.declare(count=count, capacity=25_000)
        for ordinal in range(count):
            row = {'key': rng.randrange(-5, 6), 'ordinal': ordinal, 'payload': '重复' if ordinal % 3 else 'case'}
            originals.append(row)
            runs[f'run-{rng.randrange(6)}'].append(row)
        for name, values in runs.items():
            self.run_rows(name, sorted(values, key=lambda row: (row['key'], row['ordinal'])))
        seal = self.command('seal-dataset', dataset=self.source)['seal']
        self.plan(seal, runs=list(reversed(runs)))
        self.permit('sample', stride=5, phase=2)
        self.start(reservation=20_000)
        while self.handle('merge-step', limit=rng.randrange(1, 10))['status'] != 'merge_ready':
            pass
        artifact = self.handle('publish-edition')['manifest']
        oracle = sorted((row for row in originals if row['ordinal'] % 5 == 2),
                        key=lambda row: (row['key'], row['ordinal']))
        self.assertEqual(self.ordinals(artifact['manifest']), [row['ordinal'] for row in oracle])
        self.assertEqual(artifact['input_rows'], count)
        self.assert_replay()
