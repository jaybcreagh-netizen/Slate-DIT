import os
import sys
import shutil
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from PySide6.QtCore import QCoreApplication, QTimer

import db
from job_manager import JobManager
from app_models import Job, JobStatus
from workers import TransferWorker


class WindowStub:
    def __init__(self, tmp):
        self.project_path = tmp
        self.naming_preset = {}
        self.card_counter = 1
        self.source_metadata = {}
        self.global_settings = {"verification_mode": "full", "defer_post_process": True}
        self.source_frame = None
        self.dest_frame = None


def write_file(path, size_mb=1):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'wb') as f:
        f.write(b'A' * (size_mb * 1024 * 1024))


def wait_for(condition, app, timeout_ms=15000):
    elapsed = 0
    while not condition():
        app.processEvents()
        QTimer.singleShot(20, lambda: None)
        app.processEvents()
        elapsed += 20
        if elapsed > timeout_ms:
            return False
    return True


def test_retry_failed_files(app):
    tmp = tempfile.mkdtemp()
    src = os.path.join(tmp, 'card')
    dst = os.path.join(tmp, 'dst')
    src_a = os.path.join(src, 'a.mov')
    src_b = os.path.join(src, 'b.mov')
    src_c = os.path.join(src, 'c.mov')
    write_file(src_a, 1)
    write_file(src_b, 1)
    write_file(src_c, 1)
    size_a = os.path.getsize(src_a)
    size_b = os.path.getsize(src_b)
    size_c = os.path.getsize(src_c)

    job_dict = {
        'id': 'orig_1',
        'status': 'Completed with errors',
        'job_type': 'copy',
        'sources': [src],
        'destinations': [dst],
        'destination_roles': {},
        'checksum_method': 'xxHash (Fast)',
        'verification_mode': 'full',
        'metadata': {},
        'resolved_dests': {
            src_a: [os.path.join(dst, 'a.mov')],
            src_b: [os.path.join(dst, 'b.mov')],
            src_c: [os.path.join(dst, 'c.mov')],
        },
        'report': {
            'files': [
                {'source': src_a, 'status': 'Verified', 'size': size_a},
                {'source': src_b, 'status': 'Verification FAILED', 'size': size_b},
                {'source': src_c, 'status': 'Error: IsADirectoryError', 'size': size_c},
            ],
            'total_size': size_a + size_b + size_c,
        },
    }

    window = WindowStub(tmp)
    jm = JobManager(window)
    retry_id = None
    try:
        n = jm.retry_failed_files(job_dict)
        assert n == 2, f'expected 2 failed files retried, got {n}'
        assert len(jm.job_queue) == 1, f'expected exactly 1 queued retry job, got {len(jm.job_queue)}'
        retry_job = jm.job_queue[0]
        assert isinstance(retry_job, Job), 'retry job must be a Job instance'
        retry_id = retry_job.id
        assert set(retry_job.resolved_dests.keys()) == {src_b, src_c}, \
            f'retry resolved_dests must contain only failed files, got {set(retry_job.resolved_dests.keys())}'
        assert retry_job.resolved_dests[src_b] == [os.path.join(dst, 'b.mov')]
        assert retry_job.resolved_dests[src_c] == [os.path.join(dst, 'c.mov')]
        assert retry_job.report['total_size'] == size_b + size_c, \
            f"retry total_size must be b+c, got {retry_job.report['total_size']}"
        assert retry_job.skip_existing is True, 'retry job must skip existing good copies'
        print('PASS: retry_failed_files queues minimal follow-up job with only failed files')

        jm.start_or_pause_queue()
        ok = wait_for(lambda: len(jm.completed_jobs) == 1 and not jm.active_workers, app)
        assert ok, 'retry job did not finish in time'
        finished = jm.completed_jobs[0]
        assert isinstance(finished, Job) and finished.id == retry_id
        assert finished.status == JobStatus.COMPLETED, finished.status
        assert os.path.getsize(os.path.join(dst, 'b.mov')) == size_b, 'retried b.mov copy wrong size'
        assert os.path.getsize(os.path.join(dst, 'c.mov')) == size_c, 'retried c.mov copy wrong size'
        assert not os.path.exists(os.path.join(dst, 'a.mov')), 'healthy file a.mov must not be re-copied'
        print('PASS: retry queue run completes; dest b/c exist with right sizes, a untouched')

        all_ok = dict(job_dict)
        all_ok['report'] = {
            'files': [
                {'source': src_a, 'status': 'Verified', 'size': size_a},
                {'source': src_b, 'status': 'Verified', 'size': size_b},
                {'source': src_c, 'status': 'Skipped (exists)', 'size': size_c},
            ],
            'total_size': size_a + size_b + size_c,
        }
        n2 = jm.retry_failed_files(all_ok)
        assert n2 == 0, f'zero-failure report must return 0, got {n2}'
        assert len(jm.job_queue) == 0 and len(jm.completed_jobs) == 1, \
            'zero-failure report must queue nothing'
        print('PASS: zero-failure report returns 0 and queues nothing')

        rows = {d['id']: d for d in db.get_completed_jobs(window.project_path)}
        assert rows.get(retry_id, {}).get('status') == 'Completed', \
            'retry job must be journaled to DB with status Completed'
        print('PASS: retry job journaled to DB with status Completed')
    finally:
        if retry_id:
            try:
                db.delete_job(retry_id, window.project_path)
            except Exception:
                pass
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    app = QCoreApplication.instance() or QCoreApplication([])
    tmp = tempfile.mkdtemp()
    src = os.path.join(tmp, 'card')
    d1 = os.path.join(tmp, 'd1')
    write_file(os.path.join(src, 'a.mov'), 1)
    write_file(os.path.join(src, 'b.mov'), 1)

    window = WindowStub(tmp)
    journaled_uids = ('integration_1', 'cancel_me', 'legacy_1', 'interrupted_crash_test')

    try:
        jm = JobManager(window)

        job = Job(
            id='integration_1',
            sources=[src],
            destinations=[d1],
            resolved_dests={},
            skip_existing=True,
        )
        total = 0
        for root, _, files in os.walk(src):
            for f in files:
                fp = os.path.join(root, f)
                job.resolved_dests[fp] = [os.path.join(d1, f)]
                total += os.path.getsize(fp)
        job.report = {'total_size': total}

        jm.add_job_to_queue(job)
        assert isinstance(jm.job_queue[0], Job), 'queue must hold Job objects'
        dicts = jm.get_all_jobs()
        assert isinstance(dicts[0], dict) and dicts[0]['id'] == 'integration_1', 'UI contract: dicts out'

        jm.start_or_pause_queue()
        assert jm.is_running and jm.active_workers, 'worker should be running'
        assert isinstance(jm.active_workers[0].job, Job)
        assert jm.active_workers[0].job.status == JobStatus.RUNNING

        ok = wait_for(lambda: len(jm.completed_jobs) == 1 and not jm.active_workers, app)
        assert ok, 'job did not finish in time'
        finished = jm.completed_jobs[0]
        assert isinstance(finished, Job)
        assert finished.status == JobStatus.COMPLETED, finished.status
        assert finished.report['status'] == 'Completed'
        assert os.path.getsize(os.path.join(d1, 'a.mov')) == 1024 * 1024
        print('PASS: full queue run through JobManager, Job object filed with correct status')

        dicts = jm.get_all_jobs()
        assert all(isinstance(d, dict) for d in dicts)
        assert any(d['status'] == 'Completed' for d in dicts)
        print('PASS: get_all_jobs exposes plain dicts (UI contract intact)')

        completed_rows = {d['id']: d for d in db.get_completed_jobs(window.project_path)}
        assert completed_rows.get('integration_1', {}).get('status') == 'Completed', \
            'finished job must be journaled to DB with status Completed'
        print('PASS: finished job journaled to DB with status Completed')

        jm2 = JobManager(window)
        job2 = Job(id='cancel_me', sources=[src], destinations=[os.path.join(tmp, 'd2')], resolved_dests={}, report={'total_size': total})
        for fp, _ in job.resolved_dests.items():
            job2.resolved_dests[fp] = [os.path.join(tmp, 'd2', os.path.basename(fp))]
        jm2.add_job_to_queue(job2)
        jm2.start_or_pause_queue()
        jm2.cancel_queue(force=True)
        ok = wait_for(lambda: not jm2.active_workers, app)
        assert ok, 'worker did not stop after cancel'
        statuses = [j.status for j in jm2.completed_jobs]
        assert statuses.count(JobStatus.CANCELLED) == 1, f'cancel dedupe broken: {statuses}'
        assert not os.path.exists(os.path.join(tmp, 'd2', 'a.mov')), 'partial must be cleaned on cancel'
        print('PASS: cancel through JobManager — exactly one Cancelled entry, partials cleaned')

        legacy = {'id': 'legacy_1', 'status': 'Completed', 'job_type': 'copy', 'report': {'total_size': 5}}
        jm2.completed_jobs.append(legacy)
        jm2._normalize_queues()
        assert isinstance(jm2.completed_jobs[-1], Job) and jm2.completed_jobs[-1].status == JobStatus.COMPLETED
        print('PASS: legacy dict assignment from project_state normalizes safely')

        crash_uid = 'interrupted_crash_test'
        db.upsert_job(
            {
                'id': crash_uid,
                'status': 'Running',
                'job_type': 'copy',
                'sources': [src],
                'destinations': [os.path.join(tmp, 'd3')],
                'resolved_dests': {
                    fp: [os.path.join(tmp, 'd3', os.path.basename(fp))]
                    for fp, _ in job.resolved_dests.items()
                },
                'checksum_method': 'xxHash (Fast)',
                'verification_mode': 'full',
                'skip_existing': True,
                'resume_partial': True,
                'defer_post_process': True,
                'metadata': {},
                'report': {'total_size': total},
            },
            window.project_path,
        )
        db.update_job_status(crash_uid, window.project_path, 'Running')

        jm3 = JobManager(window)
        assert jm3.count_interrupted() == 1, f'expected 1 interrupted job, got {jm3.count_interrupted()}'
        restored = jm3.requeue_interrupted()
        assert restored == 1, f'requeue_interrupted returned {restored}'
        assert len(jm3.job_queue) == 1 and isinstance(jm3.job_queue[0], Job), 'requeued job must land in queue as Job'
        assert jm3.job_queue[0].id == crash_uid
        assert jm3.job_queue[0].status == JobStatus.QUEUED
        print('PASS: crashed Running row detected and requeued as QUEUED Job')

        jm3.start_or_pause_queue()
        ok = wait_for(lambda: len(jm3.completed_jobs) == 1 and not jm3.active_workers, app)
        assert ok, 'requeued job did not finish in time'
        assert jm3.completed_jobs[0].id == crash_uid
        assert jm3.completed_jobs[0].status == JobStatus.COMPLETED, jm3.completed_jobs[0].status
        assert jm3.count_interrupted() == 0, 'interrupted count must return to 0 after completion'
        print('PASS: requeued interrupted job completes; interrupted count back to 0')

        test_retry_failed_files(app)
    finally:
        for uid in journaled_uids:
            try:
                db.delete_job(uid, window.project_path)
            except Exception:
                pass
        shutil.rmtree(tmp, ignore_errors=True)

    print('\nALL INTEGRATION TESTS PASSED')


if __name__ == '__main__':
    main()
