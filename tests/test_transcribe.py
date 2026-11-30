import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import asr_pipeline as p


class TranscriptionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.db_path = self.root / 'pipeline.db'
        self.audio = self.root / 'clip.mp3'
        self.audio.write_bytes(b'audio')
        self.db = p.StateDB(self.db_path)
        self.db.upsert_videos('group', [('clip', 'clip', str(self.root/'clip.mp4'), 'clip.mp4', 5, 1)])
        self.item_id = int(self.db.get_all_group_items('group')[0]['id'])
        self.db.mark_audio_done(self.item_id, preset='asr-mp3', audio_path=self.audio,
            audio_format='mp3', audio_size_bytes=5, duration_sec=200)
        self.db.close()
        self.calls = []

    def tearDown(self):
        self.temp.cleanup()

    def row(self):
        db = p.StateDB(self.db_path)
        try:
            return dict(db.get_item(self.item_id))
        finally:
            db.close()

    def run_cli(self, http, *extra):
        args = p.build_parser().parse_args(['--db', str(self.db_path), 'transcribe',
            '--url', 'http://fixture.local', '--group', 'group', '--prefetch', '0',
            '--concurrency', '1', '--poll-retries', '0', '--output-dir', str(self.root/'out'), *extra])
        with patch.object(p, '_http_request', side_effect=http), contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            return p.cmd_transcribe(args)

    def success(self, method, url, **kwargs):
        self.calls.append((method, url))
        if method == 'POST':
            payload = {'task_id': 'task-1'}
        elif '/subtitle?' in url:
            return 200, b'1\n00:00:00,000 --> 00:00:01,000\nhello\n', 'text/plain'
        else:
            payload = {'status': 'completed', 'text': 'hello', 'segments': [{'start': 0, 'end': 1, 'text': 'hello'}]}
        return 200, json.dumps(payload).encode(), 'application/json'

    def sync_success(self, method, url, **kwargs):
        self.calls.append((method, url))
        return 200, b'{"text":"hello"}', 'application/json'

    def test_committed_sync_result_recovers_without_another_request(self):
        with patch.object(p.StateDB, 'mark_asr_done', side_effect=OSError('DB completion unavailable')):
            self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync'), 2)
        self.assertTrue((self.root/'out/group/.clip.complete.json').is_file())
        attempts = self.row()['asr_attempts']
        self.calls.clear()
        self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync'), 0)
        self.assertEqual(self.calls, [])
        self.assertEqual(self.row()['asr_status'], 'done')
        self.assertEqual(self.row()['asr_attempts'], attempts)

    def test_sync_failure_payload_never_commits_a_result(self):
        def rejected(method, url, **kwargs):
            self.calls.append((method, url))
            return 200, b'{"status":"failed","text":"stale"}', 'application/json'
        self.assertEqual(self.run_cli(rejected, '--mode', 'sync'), 2)
        self.assertEqual(len(self.calls), 1)
        self.assertNotEqual(self.row()['asr_status'], 'done')
        self.assertFalse((self.root/'out/group/.clip.complete.json').exists())

    def test_failed_overwrite_preserves_text_but_cannot_recover_old_success(self):
        self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync'), 0)
        old_text = (self.root/'out/group/clip.txt').read_bytes()
        old_srt = (self.root/'out/group/clip.srt').read_bytes()
        self.calls.clear()
        def rejected(method, url, **kwargs):
            self.calls.append((method, url))
            return 200, b'{"success":false,"text":"stale"}', 'application/json'
        self.assertEqual(self.run_cli(rejected, '--mode', 'sync', '--overwrite'), 2)
        self.assertEqual([method for method, _ in self.calls], ['POST'])
        self.assertEqual((self.root/'out/group/clip.txt').read_bytes(), old_text)
        self.assertEqual((self.root/'out/group/clip.srt').read_bytes(), old_srt)
        self.assertFalse((self.root/'out/group/.clip.complete.json').exists())
        self.calls.clear()
        self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync'), 0)
        self.assertEqual([method for method, _ in self.calls], ['POST'])

    def test_public_snapshot_cannot_adopt_local_completion(self):
        self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync'), 0)
        self.update_row(asr_status='pending')
        db = p.StateDB(self.db_path)
        try:
            with db._lock, db.conn:
                db.conn.execute('CREATE TABLE snapshot_metadata (key TEXT PRIMARY KEY, value TEXT)')
                db.conn.execute("INSERT INTO snapshot_metadata VALUES ('profile','public')")
        finally:
            db.close()
        self.calls.clear()
        with self.assertRaisesRegex(ValueError, 'archive index'):
            self.run_cli(self.sync_success)
        self.assertEqual(self.calls, [])
        self.assertEqual(self.row()['asr_status'], 'pending')

    def update_row(self, **values):
        db = p.StateDB(self.db_path)
        try:
            with db._lock, db.conn:
                db.conn.execute('UPDATE media_items SET ' + ','.join(key+'=?' for key in values) + ' WHERE id=?',
                                (*values.values(), self.item_id))
        finally:
            db.close()

    def test_local_recovery_covers_states_and_prefetch_without_http(self):
        for status, phase, task in (('pending', None, None), ('failed', None, None),
                                    ('running', 'writing', 'task-1'), ('queued', 'polling', 'task-1'),
                                    ('running', 'submission_unknown', None)):
            for prefetch in ('0', '2'):
                with self.subTest(status=status, phase=phase, prefetch=prefetch):
                    self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync', '--overwrite', '--save-json'), 0)
                    self.update_row(asr_status=status, asr_phase=phase, asr_task_id=task,
                                    txt_path=None, srt_path=None, json_path=None)
                    before = self.row()
                    self.calls.clear()
                    self.assertEqual(self.run_cli(self.sync_success, '--prefetch', prefetch, '--save-json', '--watch'), 0)
                    self.assertEqual(self.calls, [])
                    after = self.row()
                    self.assertEqual(after['asr_status'], 'done')
                    self.assertEqual(after['asr_attempts'], before['asr_attempts'])
                    self.assertEqual(after['asr_task_id'], task)
                    self.assertTrue(Path(after['json_path']).is_file())

    def test_local_recovery_does_not_bypass_identity_or_explicit_rebuild(self):
        for change in ('reset', 'missing_fingerprint', 'language', 'audio', 'digest', 'overwrite'):
            with self.subTest(change=change):
                self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync', '--overwrite'), 0)
                before = self.row()['asr_attempts']
                self.update_row(asr_status='failed')
                extra = []
                if change == 'reset':
                    db = p.StateDB(self.db_path)
                    try:
                        db.reset_items('asr', ['failed'])
                    finally:
                        db.close()
                elif change == 'missing_fingerprint':
                    self.update_row(asr_fingerprint=None)
                elif change == 'language':
                    extra = ['--language', 'zh']
                elif change == 'audio':
                    self.audio.write_bytes(self.audio.read_bytes() + b'changed')
                elif change == 'digest':
                    (self.root/'out/group/clip.txt').write_text('corrupted', encoding='utf-8')
                else:
                    extra = ['--overwrite']
                self.calls.clear()
                self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync', *extra), 0)
                self.assertEqual([method for method, _ in self.calls], ['POST'])
                self.assertEqual(self.row()['asr_attempts'], before + 1)

    def test_valid_marker_does_not_bypass_active_endpoint_or_missing_identity(self):
        for change in ('endpoint', 'fingerprint'):
            with self.subTest(change=change):
                self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync', '--overwrite'), 0)
                self.update_row(asr_status='queued', asr_task_id='task-1', asr_phase='submitting')
                self.update_row(**({'asr_server_url': 'http://other.local'} if change == 'endpoint' else {'asr_fingerprint': None}))
                attempts = self.row()['asr_attempts']
                self.calls.clear()
                self.assertEqual(self.run_cli(self.success), 2)
                self.assertEqual(self.calls, [])
                self.assertEqual(self.row()['asr_task_id'], 'task-1')
                self.assertEqual(self.row()['asr_attempts'], attempts)

    def test_no_retry_failed_preserves_local_recovery_selection(self):
        self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync'), 0)
        self.update_row(asr_status='failed')
        self.calls.clear()
        self.assertEqual(self.run_cli(self.sync_success, '--no-retry-failed'), 0)
        self.assertEqual(self.calls, [])
        self.assertEqual(self.row()['asr_status'], 'failed')

    def test_local_recovery_db_failure_never_falls_back_to_http(self):
        self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync'), 0)
        self.update_row(asr_status='failed')
        self.calls.clear()
        with patch.object(p.StateDB, 'mark_asr_done', side_effect=OSError('still unavailable')):
            self.assertEqual(self.run_cli(self.sync_success), 2)
        self.assertEqual(self.calls, [])
        self.assertTrue((self.root/'out/group/.clip.complete.json').is_file())
        self.assertEqual(self.run_cli(self.sync_success), 0)
        self.assertEqual(self.calls, [])

    def test_reconcile_and_transcribe_share_local_completion_rules(self):
        self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync', '--save-json'), 0)
        self.update_row(asr_status='pending', txt_path=None, srt_path=None, json_path=None)
        args = p.build_parser().parse_args(['--db', str(self.db_path), 'reconcile', '--output-dir', str(self.root/'out')])
        self.calls.clear()
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(p.cmd_reconcile(args), 0)
        self.assertEqual(self.row()['asr_status'], 'pending')
        args.apply = True
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(p.cmd_reconcile(args), 0)
        self.assertEqual(self.row()['asr_status'], 'done')
        self.assertTrue(Path(self.row()['json_path']).is_file())
        self.assertEqual(self.calls, [])

    def test_reconcile_reports_output_conflicts_without_adopting_marker(self):
        self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync'), 0)
        self.update_row(asr_status='failed')
        db = p.StateDB(self.db_path)
        try:
            db.upsert_videos('group', [('other', 'other', str(self.root/'clip.mkv'), 'clip.mkv', 5, 1)])
        finally:
            db.close()
        args = p.build_parser().parse_args(['--db', str(self.db_path), 'reconcile', '--output-dir', str(self.root/'out')])
        for apply in (False, True):
            with self.subTest(apply=apply):
                args.apply = apply
                output = io.StringIO()
                with contextlib.redirect_stdout(output):
                    self.assertEqual(p.cmd_reconcile(args), 2)
                self.assertIn('collision', output.getvalue())
                self.assertEqual(self.row()['asr_status'], 'failed')

    def add_recorded_output_owner(self, group, **paths):
        db = p.StateDB(self.db_path)
        try:
            db.upsert_videos(group, [('owner', 'owner', str(self.root/'owner.mp4'), 'owner.mp4', 5, 1)])
            owner = next(row for row in db.all_items() if row['video_rel_path'] == 'owner.mp4')
            with db._lock, db.conn:
                db.conn.execute('UPDATE media_items SET asr_status=\'done\', txt_path=?, srt_path=?, json_path=? WHERE id=?',
                                (paths.get('txt_path'), paths.get('srt_path'), paths.get('json_path'), owner['id']))
            return int(owner['id'])
        finally:
            db.close()

    def test_recorded_output_ownership_blocks_transcription(self):
        self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync', '--save-json'), 0)
        paths = p.build_output_paths(self.root/'out', 'group', 'clip.mp4', True)
        original_files = {kind: path.read_bytes() for kind, path in paths.items()}
        original_row = self.row()
        for group in ('group', 'other-group'):
            for kind in ('txt', 'srt', 'json', 'marker'):
                field = kind + '_path' if kind != 'marker' else 'json_path'
                owner_id = self.add_recorded_output_owner(group, **{field: str(paths[kind])})
                for options, recover in (((), True), (('--overwrite',), True),
                                         (('--mode', 'async', '--prefetch', '2'), True),
                                         (('--mode', 'async', '--prefetch', '2', '--save-json'), False)):
                    with self.subTest(group=group, kind=kind, options=options, recover=recover):
                        for name, content in original_files.items():
                            paths[name].write_bytes(content)
                        active = recover and '--prefetch' in options
                        self.update_row(asr_status='queued' if active else 'pending', txt_path=None, srt_path=None, json_path=None,
                                        asr_phase='polling' if active else None, asr_task_id='known-task' if active else None,
                                        asr_attempts=original_row['asr_attempts'],
                                        asr_fingerprint=original_row['asr_fingerprint'] if recover else None)
                        before = self.row()
                        self.calls.clear()
                        self.assertEqual(self.run_cli(self.success, '--ids', str(self.item_id), *options), 2)
                        self.assertEqual(self.calls, [])
                        after = self.row()
                        for key in ('asr_status', 'asr_phase', 'asr_attempts', 'asr_task_id', 'asr_fingerprint', 'txt_path', 'srt_path', 'json_path'):
                            self.assertEqual(after[key], before[key], key)
                        self.assertEqual({kind: path.read_bytes() for kind, path in paths.items()}, original_files)
                db = p.StateDB(self.db_path)
                try:
                    with db._lock, db.conn:
                        db.conn.execute('DELETE FROM media_items WHERE id=?', (owner_id,))
                finally:
                    db.close()

    def test_reconcile_group_checks_recorded_owners_outside_selection(self):
        self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync'), 0)
        self.update_row(asr_status='pending')
        self.add_recorded_output_owner('other-group', txt_path=str(self.root/'out/group/clip.txt'))
        args = p.build_parser().parse_args(['--db', str(self.db_path), 'reconcile', '--group', 'group',
                                          '--output-dir', str(self.root/'out')])
        for apply in (False, True):
            with self.subTest(apply=apply):
                args.apply = apply
                with contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(p.cmd_reconcile(args), 2)
                self.assertEqual(self.row()['asr_status'], 'pending')

    def test_reconcile_historical_marker_json_checks_other_recorded_owners(self):
        self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync', '--save-json'), 0)
        self.update_row(asr_status='pending', json_path=None)
        paths = p.build_output_paths(self.root/'out', 'group', 'clip.mp4', True)
        self.add_recorded_output_owner('other-group', json_path=str(paths['json']))
        original_files = {kind: path.read_bytes() for kind, path in paths.items()}
        args = p.build_parser().parse_args(['--db', str(self.db_path), 'reconcile', '--group', 'group',
                                          '--output-dir', str(self.root/'new-out')])
        for apply in (False, True):
            with self.subTest(apply=apply):
                args.apply = apply
                with contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(p.cmd_reconcile(args), 2)
                self.assertEqual(self.row()['asr_status'], 'pending')
                self.assertIsNone(self.row()['json_path'])
                self.assertEqual({kind: path.read_bytes() for kind, path in paths.items()}, original_files)

    def test_marker_provenance_and_optional_json_name_must_match(self):
        for change in ('producer', 'schema', 'input_path', 'json_name'):
            with self.subTest(change=change):
                self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync', '--overwrite', '--save-json'), 0)
                marker_path = self.root/'out/group/.clip.complete.json'
                marker = json.loads(marker_path.read_text(encoding='utf-8'))
                if change == 'producer':
                    marker['producer'] = 'pi'
                elif change == 'schema':
                    marker['schema_version'] = 2
                elif change == 'input_path':
                    marker['input_path'] = str(self.root/'different.mp3')
                else:
                    (marker_path.parent/'other.json').write_bytes((marker_path.parent/'clip.json').read_bytes())
                    marker['files']['json']['name'] = 'other.json'
                marker_path.write_text(json.dumps(marker), encoding='utf-8')
                self.update_row(asr_status='pending')
                self.calls.clear()
                self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync'), 0)
                self.assertEqual([method for method, _ in self.calls], ['POST'])

    def test_local_recovery_counts_toward_limit(self):
        self.assertEqual(self.run_cli(self.sync_success, '--mode', 'sync'), 0)
        self.update_row(asr_status='failed')
        db = p.StateDB(self.db_path)
        try:
            db.upsert_videos('group', [('second', 'second', str(self.root/'second.mp4'), 'second.mp4', 5, 1)])
            second = next(r for r in db.all_items() if r['id'] != self.item_id)
            db.mark_audio_done(second['id'], preset='asr-mp3', audio_path=self.audio,
                               audio_format='mp3', audio_size_bytes=5, duration_sec=1)
        finally:
            db.close()
        self.calls.clear()
        self.assertEqual(self.run_cli(self.sync_success, '--limit', '1'), 0)
        self.assertEqual(self.calls, [])
        db = p.StateDB(self.db_path)
        try:
            self.assertEqual(db.get_item(second['id'])['asr_attempts'], 0)
            with db._lock:
                run = db.conn.execute('SELECT * FROM pipeline_runs ORDER BY id DESC LIMIT 1').fetchone()
            self.assertEqual(run['total_count'], 1)
            self.assertEqual(run['done_count'], 1)
        finally:
            db.close()

    def test_http_error_retains_status_and_both_retry_after_formats(self):
        for value in ('120', 'Thu, 01 Jan 1970 00:18:40 GMT'):
            error = p.urllib.error.HTTPError('http://fixture.local', 429, 'limited', {'Retry-After': value}, io.BytesIO(b'wait'))
            with self.subTest(header=value), patch.object(p.urllib.request, 'urlopen', side_effect=error), patch.object(p.time, 'time', return_value=1000):
                with self.assertRaises(p.AsrHttpError) as raised:
                    p._http_request('GET', 'http://fixture.local')
                self.assertEqual(raised.exception.status, 429)
                self.assertEqual(raised.exception.retry_after, 120)

    def test_poll_respects_retry_after_without_reposting(self):
        client_type = p.AsrClient
        waits = []
        polls = 0
        def http(method, url, **kwargs):
            nonlocal polls
            if method == 'GET' and '/subtitle?' not in url:
                polls += 1
                if polls == 1:
                    self.calls.append((method, url))
                    raise p.AsrHttpError(429, 'limited', 120)
            return self.success(method, url, **kwargs)
        with patch.object(p, 'AsrClient', side_effect=lambda ep, args, stop: client_type(ep, args, stop, wait=waits.append)):
            self.assertEqual(self.run_cli(http, '--poll-retries', '1'), 0)
        self.assertEqual(waits, [120])
        self.assertEqual(sum(method=='POST' for method, _ in self.calls), 1)

    def test_transient_poll_failure_resumes_without_post(self):
        def failing(method, url, **kwargs):
            if method == 'POST':
                return self.success(method, url, **kwargs)
            self.calls.append((method, url))
            raise TimeoutError('temporary poll failure')
        self.assertEqual(self.run_cli(failing), 2)
        row = self.row()
        self.assertEqual(row['asr_task_id'], 'task-1')
        self.assertIn(row['asr_status'], ('queued', 'running'))
        self.calls.clear()
        self.assertEqual(self.run_cli(self.success), 0)
        self.assertNotIn('POST', [method for method, _ in self.calls])

    def test_task_id_and_polling_phase_are_committed_together(self):
        update = p.StateDB.update_asr_progress
        persisted = []

        def interrupt_after_save(db, item_id, **kwargs):
            update(db, item_id, **kwargs)
            if kwargs.get('message') == 'task created':
                persisted.append(self.row())
                raise p.RecoverableTaskError('interrupted after task identity commit')

        with patch.object(p.StateDB, 'update_asr_progress', interrupt_after_save):
            self.assertEqual(self.run_cli(self.success), 2)
        self.assertEqual(len(persisted), 1)
        self.assertEqual(persisted[0]['asr_task_id'], 'task-1')
        self.assertEqual(persisted[0]['asr_phase'], 'polling')
        self.calls.clear()
        self.assertEqual(self.run_cli(self.success), 0)
        self.assertNotIn('POST', [method for method, _ in self.calls])
        self.assertEqual(self.row()['asr_attempts'], 1)

    def test_known_task_with_stale_submission_phase_resumes(self):
        def fail_poll(method, url, **kwargs):
            if method == 'POST':
                return self.success(method, url, **kwargs)
            raise TimeoutError('temporarily offline')

        for phase in ('submitting', 'submission_unknown'):
            for prefetch in ('0', '2'):
                with self.subTest(phase=phase, prefetch=prefetch):
                    self.assertEqual(self.run_cli(fail_poll, '--overwrite'), 2)
                    db = p.StateDB(self.db_path)
                    try:
                        db.set_asr_phase(self.item_id, phase)
                    finally:
                        db.close()
                    attempts = self.row()['asr_attempts']
                    self.calls.clear()
                    self.assertEqual(self.run_cli(self.success, '--prefetch', prefetch), 0)
                    self.assertNotIn('POST', [method for method, _ in self.calls])
                    self.assertIn(('GET', 'http://fixture.local/v1/asr/tasks/task-1'), self.calls)
                    self.assertEqual(self.row()['asr_attempts'], attempts)

    def test_stale_phase_does_not_bypass_task_identity_checks(self):
        def fail_poll(method, url, **kwargs):
            if method == 'POST':
                return self.success(method, url, **kwargs)
            raise TimeoutError('temporarily offline')

        for options, legacy in ((('--language', 'zh'), False),
                                (('--url', 'http://other.local'), False),
                                ((), True)):
            with self.subTest(options=options, legacy=legacy):
                self.assertEqual(self.run_cli(fail_poll, '--overwrite'), 2)
                db = p.StateDB(self.db_path)
                try:
                    db.set_asr_phase(self.item_id, 'submitting')
                    if legacy:
                        with db._lock, db.conn:
                            db.conn.execute('UPDATE media_items SET asr_fingerprint=NULL WHERE id=?', (self.item_id,))
                finally:
                    db.close()
                attempts = self.row()['asr_attempts']
                self.calls.clear()
                self.assertEqual(self.run_cli(self.success, *options), 2)
                self.assertEqual(self.calls, [])
                self.assertEqual(self.row()['asr_task_id'], 'task-1')
                self.assertEqual(self.row()['asr_attempts'], attempts)

    def test_unknown_submission_is_not_repeated(self):
        def timeout(method, url, **kwargs):
            self.calls.append((method, url))
            raise TimeoutError('upload result unknown')
        self.assertEqual(self.run_cli(timeout), 2)
        self.assertEqual(self.row()['asr_phase'], 'submission_unknown')
        self.calls.clear()
        self.assertEqual(self.run_cli(self.success), 2)
        self.assertEqual(self.calls, [])

    def test_done_result_is_not_resubmitted_and_changed_options_invalidate(self):
        self.assertEqual(self.run_cli(self.success), 0)
        self.calls.clear()
        self.assertEqual(self.run_cli(self.success), 0)
        self.assertEqual(self.calls, [])
        self.assertEqual(self.run_cli(self.success, '--language', 'zh'), 0)
        self.assertIn('POST', [method for method, _ in self.calls])

    def test_local_write_failure_preserves_remote_task(self):
        with patch.object(p.TranscriptStore, 'commit', side_effect=OSError('disk full')):
            self.assertEqual(self.run_cli(self.success), 2)
        self.assertNotIn('DELETE', [method for method, _ in self.calls])
        self.assertEqual(self.row()['asr_task_id'], 'task-1')
        self.calls.clear()
        self.assertEqual(self.run_cli(self.success), 0)
        self.assertNotIn('POST', [method for method, _ in self.calls])

    def test_conflicting_output_names_never_upload(self):
        db = p.StateDB(self.db_path)
        db.upsert_videos('group', [('clip2', 'clip', str(self.root/'clip.mkv'), 'clip.mkv', 5, 1)])
        item_id = int(db.get_all_group_items('group')[0]['id'])
        # Locate the second record without relying on sort order.
        item_id = next(int(r['id']) for r in db.get_all_group_items('group') if r['video_rel_path']=='clip.mkv')
        db.mark_audio_done(item_id, preset='asr-mp3', audio_path=self.audio,
            audio_format='mp3', audio_size_bytes=5, duration_sec=200)
        db.close()
        self.assertEqual(self.run_cli(self.success), 2)
        self.assertEqual(self.calls, [])

    def test_active_task_option_change_requires_explicit_overwrite(self):
        def fail_poll(method, url, **kwargs):
            if method == 'POST':
                return self.success(method, url, **kwargs)
            raise TimeoutError('temporarily offline')
        self.assertEqual(self.run_cli(fail_poll), 2)
        self.calls.clear()
        self.assertEqual(self.run_cli(self.success, '--language', 'zh'), 2)
        self.assertEqual(self.calls, [])
        self.assertEqual(self.row()['asr_task_id'], 'task-1')
        self.assertEqual(self.run_cli(self.success, '--language', 'zh', '--overwrite'), 0)
        self.assertIn('POST', [method for method, _ in self.calls])

    def test_known_async_task_resumes_even_if_sync_routing_selected(self):
        def fail_poll(method, url, **kwargs):
            if method == 'POST':
                return self.success(method, url, **kwargs)
            raise TimeoutError('temporarily offline')
        self.assertEqual(self.run_cli(fail_poll), 2)
        self.calls.clear()
        self.assertEqual(self.run_cli(self.success, '--mode', 'sync'), 0)
        self.assertNotIn('POST', [method for method, _ in self.calls])

    def test_json_gap_does_not_convert_done_into_failed_and_reupload(self):
        self.assertEqual(self.run_cli(self.success), 0)
        self.calls.clear()
        self.assertEqual(self.run_cli(self.success, '--save-json'), 2)
        self.assertEqual(self.row()['asr_status'], 'done')
        self.assertEqual(self.calls, [])
        self.assertEqual(self.run_cli(self.success, '--save-json'), 2)
        self.assertEqual(self.calls, [])

    def test_json_output_cannot_overwrite_another_completion_marker(self):
        db = p.StateDB(self.db_path)
        db.upsert_videos('group', [('other', 'other', str(self.root/'.clip.complete.mp4'), '.clip.complete.mp4', 5, 1)])
        item_id = next(int(r['id']) for r in db.get_all_group_items('group') if r['video_rel_path']=='.clip.complete.mp4')
        db.mark_audio_done(item_id, preset='asr-mp3', audio_path=self.audio,
            audio_format='mp3', audio_size_bytes=5, duration_sec=200)
        db.close()
        self.assertEqual(self.run_cli(self.success, '--save-json'), 2)
        self.assertEqual(self.calls, [])

    def test_prefetch_uses_same_task_and_attempt_rules(self):
        self.assertEqual(self.run_cli(self.success, '--prefetch', '2'), 0)
        self.assertEqual(sum(method=='POST' for method, _ in self.calls), 1)
        self.assertEqual(self.row()['asr_attempts'], 1)
        self.assertEqual(self.row()['asr_phase'], None)

    def test_reconcile_defaults_to_dry_run_then_repairs(self):
        self.assertEqual(self.run_cli(self.success), 0)
        row = self.row()
        Path(row['srt_path']).unlink()
        args = p.build_parser().parse_args(['--db', str(self.db_path), 'reconcile'])
        with contextlib.redirect_stdout(io.StringIO()):
            p.cmd_reconcile(args)
        self.assertEqual(self.row()['asr_status'], 'done')
        args.apply = True
        with contextlib.redirect_stdout(io.StringIO()):
            p.cmd_reconcile(args)
        self.assertEqual(self.row()['asr_status'], 'pending')


if __name__ == '__main__':
    unittest.main()
