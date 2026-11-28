"""
The features that came from the August line, run on the November copy
engine: destination roles, ASC MHL history checks, retrying failed files,
finishing jobs cut off by a crash, and live scan feedback.
"""
import os
import queue
import shutil
import tempfile
import time
import unittest
from unittest.mock import MagicMock

from PySide6.QtCore import QCoreApplication

import db
from job_manager import JobManager, failed_files
from test_progress import MB, _Recorder, _WindowStub, _write
from workers import MHLVerifyWorker, ScanWorker, TransferWorker, resolve_dest_roots


def _run_transfer(tmp, files, dest_names, roles=None, mode='full'):
    """Copies `files` (names under card/) to each destination; returns the report."""
    card = os.path.join(tmp, 'card')
    file_queue = queue.Queue()
    total = 0
    for name, size_mb in files:
        src = os.path.join(card, name)
        _write(src, size_mb)
        total += size_mb * MB
    roots = [os.path.join(tmp, d, 'A001') for d in dest_names]
    for name, size_mb in files:
        file_queue.put({'source': os.path.join(card, name), 'size': size_mb * MB, 'base_source_path': card,
                        'destinations': [os.path.join(r, name) for r in roots], 'dest_roots': roots})
    file_queue.put(None)
    job = {'id': 'job_x', 'sources': [card], 'destinations': [os.path.join(tmp, d) for d in dest_names],
           'destination_roles': roles or {}, 'checksum_method': 'xxHash (Fast)', 'verification_mode': mode,
           'report': {'total_size': total}, 'metadata': {}, 'file_queue': file_queue}
    worker = TransferWorker(job, tmp)
    worker.progress, worker.file_progress = _Recorder(), _Recorder()
    worker.job_finished, worker.error = _Recorder(), _Recorder()
    worker.run()
    return worker.job_finished.calls[0][0], roots


def _verify(mhl_path, target_dir=''):
    worker = MHLVerifyWorker({'id': 'mhl_x', 'mhl_file': mhl_path, 'target_dir': target_dir})
    worker.progress, worker.file_progress = _Recorder(), _Recorder()
    worker.job_finished, worker.error = _Recorder(), _Recorder()
    worker.run()
    return worker.job_finished.calls[0][0]


class _TempCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)


class TestDestinationRoles(_TempCase):
    def test_every_copy_carries_its_drive_role(self):
        roles = {os.path.join(self.tmp, 'SHUTTLE'): 'Primary', os.path.join(self.tmp, 'RAID'): 'Secondary'}
        report, _ = _run_transfer(self.tmp, [('A001C001.mov', 2)], ['SHUTTLE', 'RAID'], roles)
        self.assertEqual(report['status'], 'Completed', report['errors'])
        by_drive = {d['path'].split(os.sep)[-3]: d['role'] for d in report['files'][0]['destinations']}
        self.assertEqual(by_drive, {'SHUTTLE': 'Primary', 'RAID': 'Secondary'})


class TestAscmhlHistoryCheck(_TempCase):
    def test_the_history_slate_writes_can_be_checked_again(self):
        report, roots = _run_transfer(self.tmp, [('A001C001.mov', 2), ('A001C002.mov', 1)], ['SHUTTLE'])
        self.assertEqual(report['status'], 'Completed', report['errors'])
        history = os.path.join(roots[0], 'ascmhl')
        self.assertTrue(os.path.isdir(history), 'no ascmhl folder was written')

        result = _verify(history)  # no target folder: the history's own parent is used
        self.assertEqual(result['status'], 'Completed', result)
        self.assertEqual((result['verified_count'], result['failed_count'], result['missing_count']), (2, 0, 0))
        self.assertTrue(result['ascmhl'])

    def test_a_changed_and_a_missing_file_are_caught(self):
        _, roots = _run_transfer(self.tmp, [('A001C001.mov', 1), ('A001C002.mov', 1)], ['SHUTTLE'])
        with open(os.path.join(roots[0], 'A001C001.mov'), 'r+b') as f:
            f.seek(1000)
            f.write(b'\x00\x01\x02')
        os.remove(os.path.join(roots[0], 'A001C002.mov'))
        result = _verify(os.path.join(roots[0], 'ascmhl'))
        self.assertEqual(result['status'], 'Completed with issues')
        self.assertEqual((result['failed_count'], result['missing_count']), (1, 1))

    def test_an_empty_history_folder_fails_loudly(self):
        empty = os.path.join(self.tmp, 'ascmhl')
        os.makedirs(empty)
        self.assertEqual(_verify(empty, self.tmp)['status'], 'Failed')


class _QueueCase(_TempCase):
    def setUp(self):
        super().setUp()
        self.app = QCoreApplication.instance() or QCoreApplication([])
        self.original_interval = TransferWorker.PROGRESS_INTERVAL
        TransferWorker.PROGRESS_INTERVAL = 0
        self.card = os.path.join(self.tmp, 'A001')
        self.drive = os.path.join(self.tmp, 'SHUTTLE')
        self.project = os.path.join(self.tmp, 'project')
        os.makedirs(self.drive)
        os.makedirs(self.project)

    def tearDown(self):
        TransferWorker.PROGRESS_INTERVAL = self.original_interval
        for root, dirs, files in os.walk(self.tmp):
            for name in files:
                os.chmod(os.path.join(root, name), 0o644)
        super().tearDown()

    def manager(self):
        jm = JobManager(_WindowStub([self.card], [self.drive], self.project))
        jm.keep_awake = MagicMock()
        return jm

    def wait_idle(self, jm, timeout=60):
        end = time.monotonic() + timeout
        while (jm.is_running or jm.active_workers or jm._scanning()) and time.monotonic() < end:
            self.app.processEvents()
            time.sleep(0.005)
        for _ in range(5):
            self.app.processEvents()
        self.assertFalse(jm.is_running or jm.active_workers, 'queue did not finish')


@unittest.skipIf(hasattr(os, 'geteuid') and os.geteuid() == 0, 'root can read any file')
class TestRetryFailedFiles(_QueueCase):
    def test_only_the_failed_file_is_copied_again_into_the_same_folder(self):
        for name in ('A001C001.mov', 'A001C002.mov', 'A001C003.mov'):
            _write(os.path.join(self.card, name), 1)
        bad = os.path.join(self.card, 'A001C002.mov')
        os.chmod(bad, 0)  # the card cannot be read for this file

        jm = self.manager()
        jm.create_job_from_ui()
        self.wait_idle(jm)
        first = jm.completed_jobs[0]
        self.assertEqual(first['status'], 'Completed with errors')
        self.assertEqual([f['source'] for f in failed_files(first)], [bad])

        os.chmod(bad, 0o644)
        self.assertEqual(jm.retry_failed_files(first), 1)
        self.wait_idle(jm)
        retry = jm.completed_jobs[1]
        self.assertEqual(retry['status'], 'Completed', retry['report']['errors'])
        self.assertEqual([f['source'] for f in retry['report']['files']], [bad])
        self.assertEqual(sorted(os.listdir(os.path.join(self.drive, 'A001'))),
                         ['A001C001.mov', 'A001C002.mov', 'A001C003.mov', 'ascmhl'])

    def test_nothing_to_retry_after_a_clean_copy(self):
        _write(os.path.join(self.card, 'A001C001.mov'), 1)
        jm = self.manager()
        jm.create_job_from_ui()
        self.wait_idle(jm)
        self.assertEqual(jm.retry_failed_files(jm.completed_jobs[0]), 0)


class TestCrashRecovery(_QueueCase):
    def test_a_job_cut_off_by_a_crash_is_finished_in_its_original_folder(self):
        names = ('A001C001.mov', 'A001C002.mov', 'A001C003.mov')
        for name in names:
            _write(os.path.join(self.card, name), 1)
        # Before the "crash": one file was finished, one was half written.
        # The folder name is not what the current settings would choose.
        old_root = os.path.join(self.drive, 'DAY01_A001')
        os.makedirs(old_root)
        shutil.copy2(os.path.join(self.card, names[0]), os.path.join(old_root, names[0]))
        with open(os.path.join(old_root, names[1] + '.slate-partial'), 'wb') as f:
            f.write(b'half')
        db.upsert_job({'id': 'Job_crashed', 'status': 'Running', 'sources': [self.card],
                       'destinations': [self.drive], 'dest_roots': {self.card: [old_root]},
                       'checksum_method': 'xxHash (Fast)', 'verification_mode': 'full',
                       'metadata': {}, 'report': {'total_size': 0}}, self.project)

        jm = self.manager()
        self.assertEqual(jm.count_interrupted(), 1)
        self.assertEqual(jm.requeue_interrupted(), 1)
        self.assertEqual(jm.requeue_interrupted(), 0, 'the same job was queued twice')
        jm.start_or_pause_queue()
        self.wait_idle(jm)

        job = jm.completed_jobs[0]
        self.assertEqual(job['status'], 'Completed', job['report']['errors'])
        statuses = {os.path.basename(f['source']): f['destinations'][0]['status'] for f in job['report']['files']}
        self.assertEqual(statuses[names[0]], 'Verified (already at destination)')
        self.assertEqual(statuses[names[1]], 'Verified')
        self.assertEqual(sorted(os.listdir(old_root)), sorted([*names, 'ascmhl']))
        self.assertFalse(os.path.exists(os.path.join(self.drive, 'A001')), 'copied into a new folder')
        self.assertEqual(jm.count_interrupted(), 0, 'finished job still marked as unfinished')

    def test_an_older_journal_row_is_finished_in_its_folder(self):
        # Rows written by the August line list every file's destinations, not the folders.
        _write(os.path.join(self.card, 'A001C001.mov'), 1)
        old_root = os.path.join(self.drive, 'DAY01')
        db.upsert_job({'id': 'Job_aug', 'status': 'Queued', 'sources': [self.card], 'destinations': [self.drive],
                       'resolved_dests': {os.path.join(self.card, 'A001C001.mov'): [os.path.join(old_root, 'A001C001.mov')]},
                       'checksum_method': 'xxHash (Fast)', 'report': {'total_size': 0}}, self.project)
        jm = self.manager()
        self.assertEqual(jm.requeue_interrupted(), 1)
        jm.start_or_pause_queue()
        self.wait_idle(jm)
        self.assertEqual(jm.completed_jobs[0]['status'], 'Completed', jm.completed_jobs[0]['report']['errors'])
        self.assertTrue(os.path.isfile(os.path.join(old_root, 'A001C001.mov')))

    def test_a_row_without_its_folders_is_not_copied_anywhere(self):
        _write(os.path.join(self.card, 'A001C001.mov'), 1)
        db.upsert_job({'id': 'Job_unknown', 'status': 'Running', 'sources': [self.card], 'destinations': [self.drive],
                       'report': {'total_size': 0}}, self.project)
        jm = self.manager()
        self.assertEqual(jm.requeue_interrupted(), 0)
        self.assertEqual(jm.count_interrupted(), 0, 'it would be offered again on every launch')
        self.assertEqual(os.listdir(self.drive), [])

    def test_a_cancelled_queue_is_not_offered_again(self):
        _write(os.path.join(self.card, 'A001C001.mov'), 8)
        jm = self.manager()
        jm.create_job_from_ui()
        jm.cancel_queue(confirm=False)
        self.wait_idle(jm)
        self.assertEqual(jm.count_interrupted(), 0)

    def test_the_folder_is_fixed_when_the_job_is_made(self):
        params = {'sources': ['/Volumes/A001'], 'destinations': ['/d1', '/d2'], 'create_source_folder': True}
        self.assertEqual(resolve_dest_roots(params), {'/Volumes/A001': ['/d1/A001', '/d2/A001']})
        params['dest_roots'] = {'/Volumes/A001': ['/d1/OLD', '/d2/OLD']}
        self.assertEqual(resolve_dest_roots(params), {'/Volumes/A001': ['/d1/OLD', '/d2/OLD']})


class TestScanFeedback(_TempCase):
    def test_scan_reports_the_card_it_is_reading(self):
        card = os.path.join(self.tmp, 'A001')
        for i in range(3):
            _write(os.path.join(card, f'C{i}.mov'), 1)
        scan = ScanWorker({'sources': [card], 'destinations': [os.path.join(self.tmp, 'D')],
                           'create_source_folder': True}, queue.Queue())
        scan.PROGRESS_INTERVAL = 0
        scan.scan_progress, scan.scan_finished = _Recorder(), _Recorder()
        scan.run()
        self.assertTrue(scan.scan_progress.calls)
        self.assertEqual({c[2] for c in scan.scan_progress.calls}, {'A001'})
        self.assertEqual(scan.scan_progress.calls[-1][:2], (3, 3.0 * MB))


if __name__ == '__main__':
    unittest.main()
