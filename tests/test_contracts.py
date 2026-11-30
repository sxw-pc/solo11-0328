from copy import deepcopy
import json
from pathlib import Path
import random

from runsort.journal import apply, audit, connection, recorded, snapshot
from runsort.service import HANDLERS, SCHEMA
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


# ---------------------------------------------------------------------------
# Two desks: each owns one SQLite file and exchanges only JSON documents.
# ---------------------------------------------------------------------------

class Desk:
    """One process: its own SQLite file, its own journal, its own commands."""

    def __init__(self, path):
        self.path = Path(path)
        self.number = 0

    def command(self, action, command_id=None, **data):
        self.number += 1
        envelope = {'id': command_id or f'{self.path.stem}-{self.number}',
                    'action': action, 'input': data}
        with connection(self.path, SCHEMA) as db:
            return apply(db, HANDLERS, envelope)

    def lookup(self, envelope):
        with connection(self.path, SCHEMA, readonly=True) as db:
            return recorded(db, envelope)

    def table(self, name):
        with connection(self.path, SCHEMA, readonly=True) as db:
            return snapshot(db, name)

    def audit(self):
        with connection(self.path, SCHEMA, readonly=True) as db:
            return audit(db, SCHEMA, HANDLERS)


class Handoff(SortCase):
    DATASET = 'museum-transfer-07'
    RUNS = {
        'east': [{'key': 10, 'ordinal': 0, 'payload': 'oxide vial'},
                 {'key': 20, 'ordinal': 3, 'payload': 'glass receipt'}],
        'old-vault': [{'key': 20, 'ordinal': 1, 'payload': 'lamp tag'}],
        'north': [{'key': 20, 'ordinal': 2, 'payload': 'ledger slip'}],
    }

    def setUp(self):
        super().setUp()
        self.exchange = Path(self.space.name) / 'exchange'
        self.exchange.mkdir()

    def desk(self, name):
        return Desk(Path(self.space.name) / f'{name}.sqlite')

    def install(self, desk):
        """Build the four-ordinal database (fixture ordinals 0..3) on one desk."""
        self.assertEqual(desk.command('create-dataset', dataset=self.DATASET, rows_expected=4,
                                      spill_ceiling=4000)['status'], 'dataset_created')
        for run, rows in self.RUNS.items():
            self.assertEqual(desk.command('add-run', dataset=self.DATASET, run=run,
                                          rows=rows)['status'], 'run_ingested')
        seal = desk.command('seal-dataset', dataset=self.DATASET)['seal']
        self.assertEqual(desk.command('check-plan', plan='plan', dataset=self.DATASET, seal=seal,
                                      runs=list(self.RUNS))['status'], 'plan_checked')
        self.assertEqual(desk.command('grant-sample', permit='digest-a', dataset=self.DATASET,
                                      issuer='digest-editor', worker='clerk', stride=2,
                                      phase=0)['status'], 'edition_authorized')
        self.assertEqual(desk.command('grant-sample', permit='digest-b', dataset=self.DATASET,
                                      issuer='digest-editor', worker='clerk', stride=2,
                                      phase=1)['status'], 'edition_authorized')
        self.assertEqual(desk.command('grant-full', permit='register', dataset=self.DATASET,
                                      issuer='records-office', worker='clerk')['status'],
                         'edition_authorized')
        return seal

    def merged(self, desk, job, permit, reservation=900):
        self.assertEqual(desk.command('start-merge', job=job, plan='plan', permit=permit,
                                      worker='clerk', reservation=reservation)['status'],
                         'merge_started')
        result = desk.command('merge-step', job=job, worker='clerk', limit=20)
        self.assertEqual((result['status'], result['visited'], result['kept']),
                         ('merge_ready', 4, 4 if permit == 'register' else 2))
        return result

    def published(self, desk, job):
        return desk.command('publish-edition', job=job, worker='clerk')['manifest']

    def write(self, name, value):
        path = self.exchange / name
        path.write_text(json.dumps(value, sort_keys=True), encoding='utf-8')
        return path

    def read(self, name):
        return json.loads((self.exchange / name).read_text(encoding='utf-8'))

    def ordinals(self, desk, manifest):
        return [(row['position'], row['ordinal']) for row in desk.table('edition_rows')
                if row['manifest'] == manifest]

    def manifests(self, desk, edition=None):
        rows = desk.table('edition_manifests')
        return [row for row in rows if edition is None or row['edition'] == edition]

    def test_digest_handoff_leaves_exactly_one_successor_of_the_old_head(self):
        main, branch = self.desk('main'), self.desk('branch')
        for desk in (main, branch):
            self.install(desk)
        # A (branch's digest) and B (main's digest) share the same old head (None).
        # B also holds an independently authorized full register, already merged.
        a_request = {'job': 'digest-a', 'worker': 'clerk', 'limit': 20}
        self.merged(branch, 'digest-a', 'digest-a')
        self.merged(main, 'digest-b', 'digest-b')
        self.merged(main, 'register', 'register', reservation=1200)

        # The main desk actually rewrites A's first item, then the process stops
        # before the publish receipt reaches the branch.
        self.merged(main, 'digest-a', 'digest-a', reservation=700)
        lost = self.published(main, 'digest-a')
        self.assertEqual(self.ordinals(main, lost['manifest']), [(0, 0), (1, 2)])
        written = main.command('handoff-edition', 'main-out', manifest=lost['manifest'],
                               peer='branch')
        self.assertEqual(written['status'], 'edition_handed_off')
        self.write('late-a.json', written['document'])
        self.assertEqual(main.lookup({'id': 'main-out', 'action': 'handoff-edition',
                                      'input': {'manifest': lost['manifest'],
                                                'peer': 'branch'}})['document'],
                         written['document'])

        # Main recovers: B's register request arrives first and truly publishes.
        register = self.published(main, 'register')
        self.assertEqual(self.ordinals(main, register['manifest']),
                         [(0, 0), (1, 1), (2, 2), (3, 3)])
        self.assertEqual(self.manifests(main, 'full')[0]['manifest'], register['manifest'])
        # B's digests still point at the old head and must not publish a second one.
        self.assertEqual(main.command('publish-edition', job='digest-b', worker='clerk')['status'],
                         'edition_head_moved')
        self.assertEqual(len(self.manifests(main, 'sample')), 1)
        # The late A is delivered to the branch, which issues it independently.
        document = self.read('late-a.json')
        adopted = branch.command('adopt-edition', 'branch-in', job='digest-a-in', plan='plan',
                                 permit='digest-a', worker='clerk', handoff=document)
        self.assertEqual(adopted['status'], 'edition_adopted')
        self.assertEqual(adopted['manifest']['manifest'], lost['manifest'])
        self.assertEqual(adopted['manifest']['predecessor'], lost['predecessor'])
        self.assertEqual(self.ordinals(branch, lost['manifest']), [(0, 0), (1, 2)])
        # One digest succesor of the old head total; no second manifest on it.
        self.assertEqual(len(self.manifests(main, 'sample')), 1)
        self.assertEqual(len(self.manifests(branch, 'sample')), 1)
        self.assertEqual([row for row in self.manifests(branch, 'sample')
                          if row['predecessor'] is None][0]['manifest'], lost['manifest'])
        # Lost receipts are recovered from each journal, not by re-executing.
        self.assertEqual(main.lookup({'id': 'main-out', 'action': 'handoff-edition',
                                      'input': {'manifest': lost['manifest'],
                                                'peer': 'branch'}}),
                         written)
        self.assertEqual(branch.lookup({'id': 'branch-in', 'action': 'adopt-edition',
                                        'input': {'job': 'digest-a-in', 'plan': 'plan',
                                                  'permit': 'digest-a', 'worker': 'clerk',
                                                  'handoff': document}}),
                         adopted)
        for desk in (main, branch):
            self.assertTrue(desk.audit()['verified'])

    def test_late_receipt_cannot_confirm_the_other_edition_line(self):
        main, branch = self.desk('main'), self.desk('branch')
        for desk in (main, branch):
            self.install(desk)
        # A publishes independently at the branch; the receipt is never sent.
        self.merged(branch, 'digest-a', 'digest-a')
        a = branch.command('publish-edition', 'branch-a-publish', job='digest-a',
                           worker='clerk')['manifest']
        self.assertEqual(self.ordinals(branch, a['manifest']), [(0, 0), (1, 2)])
        # Main's B register is independent of that and reclaims its reservation.
        self.merged(main, 'register', 'register', reservation=1200)
        before = [row for row in main.table('merge_work') if row['job'] == 'register'][0]
        self.assertEqual(before['reserved'], 1200)
        full = main.command('publish-edition', 'main-register-publish', job='register',
                            worker='clerk')['manifest']
        after = [row for row in main.table('merge_work') if row['job'] == 'register'][0]
        self.assertEqual((after['reserved'], after['used'], after['state']), (0, 0, 'published'))
        self.assertEqual(full['predecessor'], None)
        # A's late receipt/handoff arrives after the full register committed. It
        # may advance the digest head only; it can never become the full's base.
        document = branch.command('handoff-edition', manifest=a['manifest'],
                                  peer='main')['document']
        late = main.command('adopt-edition', job='late-a', plan='plan', permit='digest-a',
                            worker='clerk', handoff=document)
        self.assertEqual(late['status'], 'edition_adopted')
        self.assertEqual(late['manifest']['manifest'], a['manifest'])
        self.assertEqual(late['manifest']['predecessor'], a['predecessor'])
        self.assertEqual(self.manifests(main, 'full')[0]['manifest'], full['manifest'])
        self.assertEqual(self.manifests(main, 'full')[0]['predecessor'], None)
        # And the full register cannot be dressed up as the digest that never issued.
        full_document = main.command('handoff-edition', manifest=full['manifest'],
                                     peer='branch')['document']
        refused = branch.command('adopt-edition', job='forged', plan='plan', permit='digest-a',
                                 worker='clerk', handoff=full_document)
        self.assertEqual(refused['status'], 'handoff_edition_mismatch')
        self.assertEqual(len(self.manifests(branch, 'sample')), 1)
        # An old receipt replayed through a foreign journal is not a local decision.
        envelope = {'id': 'branch-publish', 'action': 'publish-edition',
                    'input': {'job': 'digest-a', 'worker': 'clerk'}}
        self.assertIsNone(main.lookup(envelope))
        self.assertEqual(main.lookup({'id': 'main-register-publish', 'action': 'publish-edition',
                                      'input': {'job': 'register', 'worker': 'clerk'}})['manifest'],
                         full)
        self.assertEqual(branch.lookup({'id': 'branch-a-publish', 'action': 'publish-edition',
                                        'input': {'job': 'digest-a', 'worker': 'clerk'}})['manifest'],
                         a)
        for desk in (main, branch):
            self.assertTrue(desk.audit()['verified'])

    def test_successor_uses_the_real_new_head_and_the_right_permit(self):
        main, branch = self.desk('main'), self.desk('branch')
        for desk in (main, branch):
            self.install(desk)
        self.merged(main, 'digest-a', 'digest-a')
        a = main.command('publish-edition', 'main-a-publish', job='digest-a',
                         worker='clerk')['manifest']
        self.merged(main, 'register', 'register', reservation=1200)
        full = main.command('publish-edition', 'main-register-publish', job='register',
                            worker='clerk')['manifest']
        self.write('a.json', main.command('handoff-edition', manifest=a['manifest'],
                                          peer='branch')['document'])
        branch.command('adopt-edition', job='digest-a', plan='plan', permit='digest-a',
                       worker='clerk', handoff=self.read('a.json'))

        # A successor starts from the actual committed digest head, not the old one.
        self.assertEqual(main.command('start-merge', job='digest-a-2', plan='plan',
                                      permit='digest-a', worker='clerk',
                                      reservation=900)['base_edition'], a['manifest'])
        self.assertEqual(main.command('merge-step', job='digest-a-2', worker='clerk',
                                      limit=20)['status'], 'merge_ready')
        successor = self.published(main, 'digest-a-2')
        self.assertEqual(successor['predecessor'], a['manifest'])
        self.assertEqual(self.ordinals(main, successor['manifest']), [(0, 0), (1, 2)])

        # The same-numbered old request returns its original result and leaves the head.
        replay = {'id': 'main-a-publish', 'action': 'publish-edition',
                  'input': {'job': 'digest-a', 'worker': 'clerk'}}
        self.assertEqual(main.command('publish-edition', 'main-a-publish', job='digest-a',
                                      worker='clerk')['manifest'], a)
        self.assertEqual(main.lookup(replay)['manifest'], a)
        head_digest = [row for row in main.table('edition_heads') if row['edition'] == 'sample'][0]
        self.assertEqual(head_digest['manifest'], successor['manifest'])

        # The same sealed material under the other permit must use the full head.
        self.assertEqual(main.command('start-merge', job='digest-a-2-full', plan='plan',
                                      permit='register', worker='clerk',
                                      reservation=1200)['base_edition'], full['manifest'])
        self.assertEqual(main.command('merge-step', job='digest-a-2-full', worker='clerk',
                                      limit=20)['status'], 'merge_ready')
        register = self.published(main, 'digest-a-2-full')
        self.assertEqual(register['edition'], 'full')
        self.assertEqual(register['predecessor'], full['manifest'])
        self.assertEqual(self.ordinals(main, register['manifest']),
                         [(0, 0), (1, 1), (2, 2), (3, 3)])
        heads = {row['edition']: row['manifest'] for row in main.table('edition_heads')}
        self.assertEqual(heads, {'sample': successor['manifest'], 'full': register['manifest']})
        self.assertEqual(successor['contract']['issuer'], 'digest-editor')
        self.assertEqual(register['contract']['issuer'], 'records-office')
        # A successor may build on the adopted branch head as well.
        self.assertEqual(branch.command('start-merge', job='branch-digest-2', plan='plan',
                                        permit='digest-a', worker='clerk',
                                        reservation=900)['base_edition'], a['manifest'])
        self.assertTrue(main.audit()['verified'])
        self.assertTrue(branch.audit()['verified'])
