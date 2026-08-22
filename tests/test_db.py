import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import db


def test_schema_init_idempotent():
    db._connect()
    db._connect()
    assert os.path.exists(db.DB_PATH)
    print('PASS: schema init idempotent')


def test_job_lifecycle_journal():
    project = '/fake/project'
    job = {'id': 'J_test_1', 'status': 'Queued', 'job_type': 'copy',
           'sources': ['/card'], 'destinations': ['/dest'],
           'resolved_dests': {'/card/a.mov': ['/dest/a.mov']},
           'skip_existing': True, 'report': {'total_size': 123}}
    db.upsert_job(job, project)
    assert db.count_interrupted_jobs(project) == 1

    db.update_job_status('J_test_1', project, 'Running')
    assert db.count_interrupted_jobs(project) == 1, 'Running still counts as interrupted'

    got = db.get_interrupted_jobs(project)[0]
    assert got['id'] == 'J_test_1' and got['status'] == 'Running'
    assert got['resolved_dests'] == {'/card/a.mov': ['/dest/a.mov']}
    assert got['report']['total_size'] == 123

    report = {'total_size': 123, 'status': 'Completed', 'start_time': __import__('datetime').datetime.now()}
    db.update_job_status('J_test_1', project, 'Completed', report=report)
    assert db.count_interrupted_jobs(project) == 0
    done = db.get_completed_jobs(project)
    assert len(done) == 1 and done[0]['status'] == 'Completed'
    assert isinstance(done[0]['report']['start_time'], object)
    print('PASS: job lifecycle journaling (Queued→Running→Completed)')


def test_import_dedupes():
    project = '/fake/import'
    legacy = [{'id': 'L1', 'status': 'Completed', 'job_type': 'copy', 'report': {'total_size': 5}},
              {'id': 'L2', 'status': 'Completed with errors', 'job_type': 'copy', 'report': {}}]
    assert db.import_completed_jobs(legacy, project) == 2
    assert db.import_completed_jobs(legacy, project) == 0, 'second import must dedupe'
    assert len(db.get_completed_jobs(project)) == 2
    print('PASS: legacy import with dedupe')


def test_mark_all_and_delete():
    project = '/fake/mark'
    for i in range(3):
        db.upsert_job({'id': f'M{i}', 'status': 'Queued', 'job_type': 'copy'}, project)
    assert db.count_interrupted_jobs(project) == 3
    db.mark_jobs_status('Cancelled', project)
    assert db.count_interrupted_jobs(project) == 0
    db.delete_job('M0', project)
    assert len(db.get_completed_jobs(project)) == 2
    print('PASS: mark-all-interrupted + delete')


def test_hash_cache_invalidation_by_mtime():
    path = '/card/a.mov'
    db.cache_put_hash(path, 100, 1000.0, 'xxhash64', 'deadbeef')
    assert db.cache_get_hash(path, 100, 1000.0, 'xxhash64') == 'deadbeef'
    assert db.cache_get_hash(path, 101, 1000.0, 'xxhash64') is None, 'size change must miss'
    assert db.cache_get_hash(path, 100, 2000.0, 'xxhash64') is None, 'mtime change must miss'
    assert db.cache_get_hash(path, 100, 1000.0, 'md5') is None, 'type mismatch must miss'
    db.cache_put_hash(path, 100, 2000.0, 'xxhash64', 'cafebabe')
    assert db.cache_get_hash(path, 100, 1000.0, 'xxhash64') == 'deadbeef'
    assert db.cache_get_hash(path, 100, 2000.0, 'xxhash64') == 'cafebabe'
    print('PASS: hash cache keyed by (path, size, mtime, type)')


if __name__ == '__main__':
    if os.path.exists(db.DB_PATH):
        os.remove(db.DB_PATH)
    for suffix in ('-wal', '-shm'):
        if os.path.exists(db.DB_PATH + suffix):
            os.remove(db.DB_PATH + suffix)
    db._conn = None
    try:
        test_schema_init_idempotent()
        test_job_lifecycle_journal()
        test_import_dedupes()
        test_mark_all_and_delete()
        test_hash_cache_invalidation_by_mtime()
        print('\nALL DB TESTS PASSED')
    finally:
        if db._conn is not None:
            db._conn.close()
            db._conn = None
