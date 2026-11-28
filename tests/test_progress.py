import os
import queue
import shutil
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock

os.environ.setdefault('QT_QPA_PLATFORM', 'offscreen')

from PySide6.QtCore import QCoreApplication

import copy_engine
from job_manager import JobManager
from workers import TransferWorker

MB = 1024 * 1024


class _Recorder:
    """Stands in for a Qt signal; records every emit."""

    def __init__(self):
        self.calls = []

    def emit(self, *args):
        self.calls.append(args)


def _write(path, size_mb):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'wb') as f:
        for _ in range(size_mb):
            f.write(os.urandom(MB))


class TestCopyEngineReadBackProgress(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_on_verify_counts_every_destination(self):
        src = os.path.join(self.tmp, 'card', 'clip.mov')
        _write(src, 12)
        dests = [os.path.join(self.tmp, d, 'clip.mov') for d in ('d1', 'd2')]
        seen = []
        result = copy_engine.copy_file(src, dests, 'xxHash (Fast)', 'full',
                                       on_verify=lambda done, total: seen.append((done, total)))
        self.assertTrue(all(d['ok'] for d in result['destinations']))
        self.assertTrue(seen, 'read-back progress never reported')
        self.assertEqual({t for _, t in seen}, {2 * 12 * MB})
        done = [d for d, _ in seen]
        self.assertEqual(done, sorted(done))
        self.assertEqual(done[-1], 2 * 12 * MB)

    def test_no_read_back_progress_without_checksums(self):
        src = os.path.join(self.tmp, 'card', 'clip.mov')
        _write(src, 6)
        seen = []
        copy_engine.copy_file(src, [os.path.join(self.tmp, 'd1', 'clip.mov')], 'xxHash (Fast)', 'size',
                              on_verify=lambda done, total: seen.append(done))
        self.assertEqual(seen, [])


class TestTransferWorkerLiveProgress(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.original_interval = TransferWorker.PROGRESS_INTERVAL
        TransferWorker.PROGRESS_INTERVAL = 0

    def tearDown(self):
        TransferWorker.PROGRESS_INTERVAL = self.original_interval
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _run(self, size_mb, dest_names, mode='full'):
        src_dir = os.path.join(self.tmp, 'card')
        src = os.path.join(src_dir, 'A001C001.mov')
        _write(src, size_mb)
        file_queue = queue.Queue()
        file_queue.put({
            'source': src,
            'destinations': [os.path.join(self.tmp, d, 'A001C001.mov') for d in dest_names],
            'size': size_mb * MB,
            'base_source_path': src_dir,
        })
        file_queue.put(None)
        job = {
            'id': 'job_progress', 'sources': [src_dir],
            'destinations': [os.path.join(self.tmp, d) for d in dest_names],
            'checksum_method': 'xxHash (Fast)', 'verification_mode': mode,
            'report': {'total_size': size_mb * MB}, 'metadata': {}, 'file_queue': file_queue,
        }
        worker = TransferWorker(job, self.tmp)
        worker.progress, worker.file_progress = _Recorder(), _Recorder()
        worker.job_finished, worker.error = _Recorder(), _Recorder()
        worker.run()
        report = worker.job_finished.calls[0][0]
        job_bytes = [c[1] for c in worker.progress.calls]
        labels = [(c[0], c[1]) for c in worker.file_progress.calls]
        return report, job_bytes, labels

    def _assert_live(self, job_bytes, total):
        self.assertGreaterEqual(len(job_bytes), 5, f'only {len(job_bytes)} progress updates')
        self.assertEqual(job_bytes, sorted(job_bytes), 'progress went backwards')
        self.assertTrue(all(0 <= b <= total for b in job_bytes))
        self.assertEqual(job_bytes[-1], total)

    def test_single_file_moves_during_copy_and_verify(self):
        total = 24 * MB
        report, job_bytes, labels = self._run(24, ['d1', 'd2'])
        self.assertEqual(report['status'], 'Completed', report['errors'])
        self._assert_live(job_bytes, total)
        # One copy pass and two read-backs: the copy is the first third.
        self.assertTrue(any(0 < b < total / 3 for b in job_bytes), 'nothing reported during the copy')
        self.assertTrue(any(total / 3 < b < total for b in job_bytes), 'nothing reported during the read-back')
        self.assertTrue(any(text == 'Verifying...' and 0 < pct < 100 for pct, text in labels))

    def test_size_only_mode_moves_during_copy(self):
        report, job_bytes, labels = self._run(24, ['d1'], mode='size')
        self.assertEqual(report['status'], 'Completed', report['errors'])
        self._assert_live(job_bytes, 24 * MB)
        self.assertFalse(any(text == 'Verifying...' for _, text in labels))


class _Value:
    def __init__(self, value):
        self.value = value

    def isChecked(self):
        return self.value

    def currentText(self):
        return self.value

    def get_all_paths(self):
        return self.value


class _WindowStub:
    def __init__(self, sources, destinations, project_path):
        self.source_frame = SimpleNamespace(path_list=_Value(sources))
        self.dest_frame = SimpleNamespace(path_list=_Value(destinations))
        self.naming_preset = {}
        self.card_counter = 1
        self.create_source_folder_checkbox = _Value(True)
        self.checksum_combo = _Value('xxHash (Fast)')
        self.eject_checkbox = _Value(False)
        self.source_metadata = {}
        self.global_settings = {'verification_mode': 'full', 'defer_post_process': True}
        self.project_path = project_path


class TestQueueBar(unittest.TestCase):
    """The queue bar's 100% must be the scanned size of the job, even though
    the job starts copying before the scan has finished."""

    def setUp(self):
        self.app = QCoreApplication.instance() or QCoreApplication([])
        self.tmp = tempfile.mkdtemp()
        self.original_interval = TransferWorker.PROGRESS_INTERVAL
        TransferWorker.PROGRESS_INTERVAL = 0

    def tearDown(self):
        TransferWorker.PROGRESS_INTERVAL = self.original_interval
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _wait(self, condition, timeout=60):
        end = time.monotonic() + timeout
        while not condition() and time.monotonic() < end:
            self.app.processEvents()
            time.sleep(0.005)
        return condition()

    def _run_queue(self, n_files, size_mb):
        src = os.path.join(self.tmp, 'A001')
        for i in range(n_files):
            _write(os.path.join(src, f'A001C{i:03d}.mov'), size_mb)
        project = os.path.join(self.tmp, 'project')
        os.makedirs(project)
        jm = JobManager(_WindowStub([src], [os.path.join(self.tmp, 'SHUTTLE')], project))
        jm.keep_awake = MagicMock()
        events = []
        jm.overall_progress_updated.connect(lambda p, t, s, e: events.append((p, t, s, e)))
        jm.create_job_from_ui()  # also starts the queue
        self.assertTrue(self._wait(lambda: not jm.is_running and not jm.active_workers), 'queue did not finish')
        for _ in range(5):
            self.app.processEvents()
        return jm, events

    def _assert_bar_moved(self, jm, events, total):
        self.assertEqual(jm.total_queue_size, total)
        percents = [e[0] for e in events]
        self.assertEqual(percents, sorted(percents), f'bar went backwards: {percents}')
        mid = {p for p in percents if 0 < p < 100}
        self.assertGreaterEqual(len(mid), 3, f'bar barely moved: {sorted(mid)}')
        running = [e for e in events if 0 < e[0] < 100 and e[2] > 0]
        self.assertTrue(running, 'no speed shown while copying')
        self.assertTrue(all(e[3] != 0 for e in running), 'ETA read "Done" with work left')
        self.assertEqual(events[-1][:2], (100, 'Queue completed'))

    def test_one_large_file(self):
        jm, events = self._run_queue(1, 32)
        self._assert_bar_moved(jm, events, 32 * MB)

    def test_many_files_scanned_while_copying(self):
        # The scanner reports sizes every 10 files while the copy is already running.
        jm, events = self._run_queue(35, 1)
        self._assert_bar_moved(jm, events, 35 * MB)


if __name__ == '__main__':
    unittest.main()
