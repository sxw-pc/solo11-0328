import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from runsort.demo import FIXTURE
from runsort.journal import apply, archive, audit, connection, snapshot
from runsort.service import HANDLERS, SCHEMA


class SortCase(unittest.TestCase):
    def setUp(self):
        self.space = TemporaryDirectory()
        self.addCleanup(self.space.cleanup)
        self.path = Path(self.space.name) / 'work.sqlite'
        self.number = 0
        self.fixture = json.loads(FIXTURE.read_text(encoding='utf-8-sig'))
        self.source = self.fixture['dataset']

    def command(self, action, command_id=None, **data):
        self.number += 1
        envelope = {'id': command_id or f'test-{self.number}', 'action': action, 'input': data}
        with connection(self.path, SCHEMA) as db:
            return apply(db, HANDLERS, envelope)

    def declare(self, count=8, capacity=1800):
        return self.command('create-dataset', dataset=self.source, rows_expected=count,
                            spill_ceiling=capacity)

    def run_rows(self, name, rows=None):
        if rows is None:
            rows = self.fixture['runs'][name]
        return self.command('add-run', dataset=self.source, run=name, rows=rows)

    def install(self):
        self.declare()
        for run in self.fixture['runs']:
            self.run_rows(run)
        return self.command('seal-dataset', dataset=self.source)['seal']

    def plan(self, seal, name='plan', runs=None):
        if runs is None:
            runs = list(self.fixture['runs'])
        return self.command('check-plan', plan=name, dataset=self.source, seal=seal, runs=runs)

    def permit(self, mode='full', name='permit', **overrides):
        fields = {'permit': name, 'dataset': self.source, 'worker': 'clerk'}
        if mode == 'full':
            fields.update(issuer='records-office')
        else:
            fields.update(issuer='digest-editor', stride=3, phase=0)
        return self.command(f'grant-{mode}', **(fields | overrides))

    def start(self, job='work', permit='permit', reservation=1100, **overrides):
        data = {'job': job, 'plan': 'plan', 'permit': permit, 'worker': 'clerk',
                'reservation': reservation} | overrides
        return self.command('start-merge', **data)

    def handle(self, action, job='work', **data):
        return self.command(action, **({'job': job, 'worker': 'clerk'} | data))

    def table(self, name):
        with connection(self.path, SCHEMA, readonly=True) as db:
            return snapshot(db, name)

    def ordinals(self, manifest):
        rows = sorted((row for row in self.table('edition_rows') if row['manifest'] == manifest),
                      key=lambda row: row['position'])
        return [row['ordinal'] for row in rows]

    def assert_replay(self):
        with connection(self.path, SCHEMA, readonly=True) as db:
            report = audit(db, SCHEMA, HANDLERS)
            originals = archive(db)
        self.assertEqual(report, {'verified': True, 'commands': len(originals), 'differences': []})
        other = self.path.with_name('rebuilt.sqlite')
        with connection(other, SCHEMA) as rebuilt:
            for raw in originals:
                apply(rebuilt, HANDLERS, raw)
            with connection(self.path, SCHEMA, readonly=True) as db:
                self.assertEqual(snapshot(rebuilt, 'edition_manifests'), snapshot(db, 'edition_manifests'))
                self.assertEqual(snapshot(rebuilt, 'edition_rows'), snapshot(db, 'edition_rows'))
