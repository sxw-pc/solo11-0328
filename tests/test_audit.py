from contextlib import closing
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


class AuditCLI(unittest.TestCase):
    def setUp(self):
        space = TemporaryDirectory()
        self.addCleanup(space.cleanup)
        self.path = Path(space.name) / 'transfer.sqlite'
        self.repo = Path(__file__).resolve().parents[1]
        result, observed = self.invoke('demo')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(any(row['status'] == 'spill_blocked' for row in observed))

    def invoke(self, *args, database=None):
        result = subprocess.run([sys.executable, '-B', '-m', 'runsort', '--db',
                                 str(database or self.path), *args], cwd=self.repo, capture_output=True,
                                text=True, encoding='utf-8', timeout=20)
        return result, json.loads(result.stdout)

    def test_audit_is_readonly_and_reports_three_distinct_damage_classes(self):
        result, before = self.invoke('audit')
        self.assertEqual(result.returncode, 0)
        self.assertTrue(before['verified'])
        original = self.path.read_bytes()
        self.invoke('snapshot', 'edition_manifests')
        self.assertEqual(self.path.read_bytes(), original)
        edits = {
            'projection': 'DELETE FROM edition_rows WHERE position=0',
            'raw_gap': 'DELETE FROM command_journal WHERE seq=1',
            'archived_result': '''UPDATE command_journal SET outcome='{"status":"invented"}' WHERE seq=1''',
            'journal_tail': 'DELETE FROM command_journal WHERE seq=(SELECT MAX(seq) FROM command_journal)',
        }
        for kind, sql in edits.items():
            with self.subTest(kind=kind):
                copy = self.path.with_name(f'{kind}.sqlite')
                copy.write_bytes(original)
                with closing(sqlite3.connect(copy)) as db, db:
                    db.execute(sql)
                process, audit = self.invoke('audit', database=copy)
                self.assertEqual(process.returncode, 1)
                self.assertFalse(audit['verified'])
                self.assertIn(kind, {row['kind'] for row in audit['differences']})

    def test_export_replay_and_bounded_ordered_rows(self):
        exported, raw = self.invoke('export')
        self.assertEqual(exported.returncode, 0)
        listing = self.path.with_suffix('.json')
        listing.write_text(json.dumps(raw), encoding='utf-8')
        rebuilt = self.path.with_name('rebuilt.sqlite')
        replay, _ = self.invoke('replay', str(listing), database=rebuilt)
        self.assertEqual(replay.returncode, 0)
        result, second = self.invoke('audit', database=rebuilt)
        self.assertEqual(result.returncode, 0)
        self.assertEqual(second['commands'], len(raw))
        _, manifests = self.invoke('snapshot', 'edition_manifests', database=rebuilt)
        full = next(row for row in manifests if row['edition'] == 'full')
        _, subset = self.invoke('rows', full['manifest'], '--after', '2', '--limit', '3', database=rebuilt)
        self.assertEqual([row['ordinal'] for row in subset], [1, 2, 3])
