import os
import sys
import shutil
import tempfile

os.environ.setdefault('QT_QPA_PLATFORM', 'offscreen')
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)

from PySide6.QtCore import QTimer
from PySide6.QtWidgets import QApplication

import db
from job_manager import JobManager
from app_models import Job
from workers import TransferWorker

MB = 1024 * 1024


class WindowStub:
    def __init__(self):
        self.project_path = None
        self.global_settings = {"verification_mode": "full", "defer_post_process": True}


def write_file(path, size_mb):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'wb') as f:
        for _ in range(size_mb):
            f.write(os.urandom(MB))


def make_job(job_id, src, dests, names, **overrides):
    resolved = {}
    total = 0
    for name in names:
        fp = os.path.join(src, name)
        resolved[fp] = [os.path.join(d, name) for d in dests]
        total += os.path.getsize(fp)
    job = Job(id=job_id, sources=[src], destinations=list(dests), resolved_dests=resolved,
              skip_existing=False, report={'total_size': total})
    for k, v in overrides.items():
        setattr(job, k, v)
    return job


def wait_for(condition, app, timeout_ms=30000):
    elapsed = 0
    while not condition():
        app.processEvents()
        QTimer.singleShot(10, lambda: None)
        app.processEvents()
        elapsed += 10
        if elapsed > timeout_ms:
            return False
    return True


def run_worker_collecting(job):
    worker = TransferWorker(job, None)
    worker.CHUNK_SIZE = MB
    worker.PROGRESS_INTERVAL = 0
    job_bytes = []
    file_updates = []
    reports = []
    worker.progress.connect(lambda jid, done, speed, eta: job_bytes.append(done))
    worker.file_progress.connect(lambda pct, text, path, speed: file_updates.append((pct, text)))
    worker.job_finished.connect(reports.append)
    worker.run()
    return job_bytes, file_updates, reports[0]


def assert_live_and_monotonic(job_bytes, total, min_updates):
    assert len(job_bytes) >= min_updates, f'expected at least {min_updates} progress updates, got {len(job_bytes)}'
    assert all(b >= a for a, b in zip(job_bytes, job_bytes[1:])), 'job progress went backwards'
    assert all(0 <= b <= total for b in job_bytes), 'job progress outside 0..total'
    assert job_bytes[-1] == total, f'final progress {job_bytes[-1]} != job size {total}'
    partial = [b for b in job_bytes if 0 < b < total]
    assert partial, 'no progress reported between 0 and the full job size'


def test_worker_reports_progress_inside_a_file(tmp):
    src = os.path.join(tmp, 'w1', 'card')
    dst = os.path.join(tmp, 'w1', 'dst')
    write_file(os.path.join(src, 'big.mov'), 8)
    total = 8 * MB

    job_bytes, file_updates, report = run_worker_collecting(make_job('w1', src, [dst], ['big.mov']))
    assert report['status'] == 'Completed', report
    assert_live_and_monotonic(job_bytes, total, min_updates=10)
    # Copy is the first half of a fully verified file, read-back verification the second.
    assert any(0 < b < total / 2 for b in job_bytes), 'no progress reported during the copy pass'
    assert any(total / 2 < b < total for b in job_bytes), 'no progress reported during the verify pass'
    verifying = [pct for pct, text in file_updates if text.startswith('Verifying')]
    assert any(0 < pct < 100 for pct in verifying), 'verification never reported a live percentage'
    print('PASS: single large file reports live copy and verify progress')


def test_worker_progress_two_destinations_and_modes(tmp):
    src = os.path.join(tmp, 'w2', 'card')
    d1 = os.path.join(tmp, 'w2', 'd1')
    d2 = os.path.join(tmp, 'w2', 'd2')
    write_file(os.path.join(src, 'a.mov'), 4)
    write_file(os.path.join(src, 'b.mov'), 4)
    total = 8 * MB

    job_bytes, _, report = run_worker_collecting(make_job('w2', src, [d1, d2], ['a.mov', 'b.mov']))
    assert report['status'] == 'Completed', report
    assert_live_and_monotonic(job_bytes, total, min_updates=10)

    for d in (d1, d2):
        shutil.rmtree(d)
    job_bytes, _, report = run_worker_collecting(
        make_job('w2_size', src, [d1, d2], ['a.mov', 'b.mov'], verification_mode='size'))
    assert report['status'] == 'Completed', report
    assert_live_and_monotonic(job_bytes, total, min_updates=10)
    print('PASS: live progress with two destinations in full and size-only modes')


def test_queue_bar_moves_and_finishes_complete(app, tmp):
    src = os.path.join(tmp, 'q1', 'card')
    dst = os.path.join(tmp, 'q1', 'dst')
    write_file(os.path.join(src, 'only.mov'), 48)

    original_interval = TransferWorker.PROGRESS_INTERVAL
    TransferWorker.PROGRESS_INTERVAL = 0
    try:
        jm = JobManager(WindowStub())
        events = []
        jm.overall_progress_updated.connect(lambda p, t, s, e: events.append(('progress', p, t, s, e)))
        jm.queue_state_changed.connect(lambda running, queue: events.append(('state', running)))
        jm.add_job_to_queue(make_job('q1', src, [dst], ['only.mov']))
        jm.start_or_pause_queue()
        assert wait_for(lambda: not jm.is_running and not jm.active_workers, app), 'queue did not finish'
        for _ in range(5):
            app.processEvents()
    finally:
        TransferWorker.PROGRESS_INTERVAL = original_interval

    progress = [e for e in events if e[0] == 'progress']
    percents = [e[1] for e in progress]
    assert events[0] == ('state', True), events[:3]
    assert percents[0] == 0, f'bar must be reset when a queue starts, first update was {progress[0]}'
    assert all(b >= a for a, b in zip(percents, percents[1:])), f'bar went backwards: {percents}'
    assert all(0 <= p <= 100 for p in percents), percents
    mid = sorted({p for p in percents if 0 < p < 100})
    assert len(mid) >= 5, f'a one-file job must move the bar while it copies, saw only {mid}'
    assert any(e[3] > 0 for e in progress), 'no transfer speed was ever reported'
    running = [e for e in progress if 0 < e[1] < 100 and e[3] > 0]
    assert all(e[4] != 0 for e in running), 'ETA read as done while the queue was still running'
    # The completion update has to be the last thing the UI hears, otherwise the
    # idle reset on queue_state_changed wipes the finished bar back to 0%.
    assert events[-1][:3] == ('progress', 100, 'Queue completed'), events[-3:]
    assert ('state', False) in events
    print('PASS: queue bar resets on start, moves during a single file, ends on "Queue completed"')


def test_main_window_shows_progress(app, tmp):
    import main as slate
    patched = {name: getattr(slate.MainWindow, name) for name in ('load_settings', 'save_settings', '_save_project_state')}
    for name in patched:
        setattr(slate.MainWindow, name, lambda self, *a, **k: None)
    try:
        win = slate.MainWindow()
        bar = win.overall_progress_bar
        jm = win.job_manager

        src = os.path.join(tmp, 'ui', 'card')
        dst = os.path.join(tmp, 'ui', 'dst')
        write_file(os.path.join(src, 'clip.mov'), 48)

        seen = []

        def snapshot(*_):
            seen.append((bar.value(), bar.text(), win.file_progress_label.text()))

        jm.overall_progress_updated.connect(snapshot)
        jm.job_file_progress_updated.connect(snapshot)

        original_interval = TransferWorker.PROGRESS_INTERVAL
        TransferWorker.PROGRESS_INTERVAL = 0
        try:
            jm.add_job_to_queue(make_job('ui1', src, [dst], ['clip.mov']))
            jm.start_or_pause_queue()
            assert wait_for(lambda: not jm.is_running and not jm.active_workers, app), 'queue did not finish'
            for _ in range(5):
                app.processEvents()
        finally:
            TransferWorker.PROGRESS_INTERVAL = original_interval

        values = [v for v, _, _ in seen]
        assert any(0 < v < 100 for v in values), f'toolbar bar never showed partial progress: {sorted(set(values))}'
        assert any('MB/s' in text and 'ETA' in text for _, text, _ in seen), 'bar never showed speed and ETA'
        assert any('clip.mov' in label and '%' in label for _, _, label in seen), 'file label never showed a percentage'
        assert bar.value() == 100, f'bar must stay full after the queue completes, got {bar.value()}'
        assert bar.text() == 'Queue completed', bar.text()
        assert bar.property('complete') is True
        assert win.file_progress_label.text() == 'Complete'

        win.update_overall_progress(100, 'Queue completed with errors', 0.0, 0)
        assert bar.text() == 'Queue completed with errors', bar.text()
        assert bar.property('complete') is False and bar.property('failed') is True

        win.update_overall_progress(-1, 'Verifying MHL: Parsing MHL file...', 0.0, -1)
        assert bar.value() == 0 and bar.text() == 'Verifying MHL: Parsing MHL file...', (bar.value(), bar.text())
        win.update_overall_progress(40, 'Verifying MHL: Verified file 2 of 5', 0.0, -1)
        assert bar.value() == 40 and bar.text() == '40% - Verifying MHL: Verified file 2 of 5', bar.text()
        assert bar.property('failed') is False

        jm.queue_state_changed.emit(False, [])
        assert bar.value() == 0 and bar.text() == 'Queue Idle', (bar.value(), bar.text())
        print('PASS: main window bar shows live percent, speed, ETA and keeps its completed state')
    finally:
        for name, fn in patched.items():
            setattr(slate.MainWindow, name, fn)


def main():
    app = QApplication.instance() or QApplication([])
    tmp = tempfile.mkdtemp()
    # Keep the hash cache out of the real ~/DIT_Projects/slate.db.
    db.DB_PATH = os.path.join(tmp, 'slate_test.db')
    db._conn = None
    os.chdir(REPO_ROOT)
    try:
        test_worker_reports_progress_inside_a_file(tmp)
        test_worker_progress_two_destinations_and_modes(tmp)
        test_queue_bar_moves_and_finishes_complete(app, tmp)
        test_main_window_shows_progress(app, tmp)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print('\nALL PROGRESS TESTS PASSED')


if __name__ == '__main__':
    main()
