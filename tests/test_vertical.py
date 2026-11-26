from .support import SortCase


class VerticalPaths(SortCase):
    def test_ordinal_collision_repair_then_publish_stable_cover(self):
        self.declare()
        self.run_rows('east')
        bad = [{'key': 0, 'ordinal': 0, 'payload': 'foreign occurrence'}]
        self.assertEqual(self.run_rows('bad', bad)['status'], 'ordinal_owned_by_other_run')
        self.assertEqual(self.command('seal-dataset', dataset=self.source)['first_missing'], [1, 2, 4, 5, 7])
        self.run_rows('old-vault')
        self.run_rows('north')
        sealed = self.command('seal-dataset', dataset=self.source)['seal']
        self.assertEqual(self.plan(sealed, runs=['east', 'north'])['missing'], ['old-vault'])
        self.assertEqual(self.plan(sealed)['status'], 'plan_checked')
        self.permit()
        self.start()
        self.assertEqual(self.handle('merge-step', limit=2)['visited'], 2)
        self.assertEqual(self.handle('merge-step', limit=10)['status'], 'merge_ready')
        receipt = self.handle('publish-edition')['manifest']
        self.assertEqual(self.ordinals(receipt['manifest']), [4, 0, 5, 1, 2, 3, 6, 7])
        same_payload = [row for row in self.table('edition_rows') if row['payload'] == '"glass receipt"']
        self.assertEqual([row['ordinal'] for row in same_payload], [3, 6])
        self.assert_replay()

    def test_partial_spill_rollback_reserve_and_reopen(self):
        sealed = self.install()
        self.plan(sealed)
        self.permit()
        self.start(reservation=100)
        partial = self.handle('merge-step', limit=1)
        self.assertEqual(partial['status'], 'merge_advanced')
        chunks = self.table('spill_chunks')
        positions = self.table('run_positions')
        refused = self.handle('merge-step', limit=3)
        self.assertEqual(refused['status'], 'spill_blocked')
        self.assertEqual(refused['committed_visited'], 1)
        self.assertEqual(self.table('spill_chunks'), chunks)
        self.assertEqual(self.table('run_positions'), positions)
        self.assertEqual(self.handle('reserve', reservation=1)['status'], 'reservation_below_spill')
        self.handle('reserve', reservation=1300)
        self.assertEqual(self.handle('merge-step', limit=50)['visited'], 8)
        final = self.handle('publish-edition')['manifest']
        self.assertEqual(self.ordinals(final['manifest']), [4, 0, 5, 1, 2, 3, 6, 7])
        self.assertEqual(self.table('spill_rows'), [])
        self.assertEqual(self.handle('publish-edition'), {'status': 'edition_recovered', 'manifest': final})
        self.assert_replay()

    def test_two_issuers_check_identical_plan_and_recover_separate_editions(self):
        sealed = self.install()
        self.plan(sealed)
        self.assertEqual(self.permit(issuer='digest-editor')['status'], 'full_issuer_required')
        self.permit()
        self.permit('sample', 'digest-permit')
        self.assertEqual(self.start(reservation=650, worker='editor')['status'], 'permit_binding_mismatch')
        self.start(reservation=700)
        self.start('sample-work', 'digest-permit', 300)
        self.assertEqual(self.handle('publish-edition', 'sample-work')['status'], 'merge_not_ready')
        self.handle('merge-step', limit=8)
        self.handle('merge-step', 'sample-work', limit=2)
        self.handle('merge-step', 'sample-work', limit=9)
        sample = self.handle('publish-edition', 'sample-work')['manifest']
        full = self.handle('publish-edition')['manifest']
        self.assertEqual(sample['input_seal'], full['input_seal'])
        self.assertEqual(sample['input_rows'], full['input_rows'])
        self.assertEqual(self.ordinals(sample['manifest']), [0, 3, 6])
        self.assertEqual((sample['output_rows'], full['output_rows']), (3, 8))
        self.assertEqual(self.handle('publish-edition', 'sample-work')['manifest'], sample)
        self.assert_replay()

    def test_competing_full_head_loser_releases_reservation_for_new_attempt(self):
        self.plan(self.install())
        self.permit()
        self.start('left', reservation=700)
        self.start('right', reservation=700)
        self.assertEqual(self.start('third', reservation=500)['status'], 'workspace_ceiling')
        for job in ['left', 'right']:
            self.handle('merge-step', job, limit=12)
        first = self.handle('publish-edition', 'left')['manifest']
        self.assertEqual(self.handle('publish-edition', 'right')['status'], 'edition_head_moved')
        self.handle('cancel-merge', 'right')
        self.start('third', reservation=1800)
        self.handle('merge-step', 'third', limit=12)
        followup = self.handle('publish-edition', 'third')['manifest']
        self.assertEqual(followup['predecessor'], first['manifest'])
        self.assertEqual(followup['row_fingerprint'], first['row_fingerprint'])
        self.assert_replay()
