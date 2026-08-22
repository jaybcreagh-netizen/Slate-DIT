import os
import sys
import shutil
import tempfile
import xxhash

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from workers import TransferWorker, MHLVerifyWorker, _parse_ascmhl_dir
from app_models import Job, JobStatus
from utils import paths_overlap, find_source_dest_conflicts, resolve_path_template


def make_job(tmp, sources, dests, **overrides):
    resolved = {}
    total = 0
    for s in sources:
        for root, _, files in os.walk(s):
            for f in files:
                fp = os.path.join(root, f)
                rel = os.path.relpath(fp, s)
                resolved[fp] = [os.path.join(d, rel) for d in dests]
                total += os.path.getsize(fp)
    job = Job(
        id='test_job',
        sources=sources,
        destinations=dests,
        resolved_dests=resolved,
        checksum_method='xxHash (Fast)',
        verification_mode='full',
        skip_existing=False,
        resume_partial=True,
        eject_on_completion=False,
        metadata={},
        report={'total_size': total},
    )
    for k, v in overrides.items():
        setattr(job, k, v)
    return job


def run_worker(job):
    worker = TransferWorker(job, tmp_project := tempfile.mkdtemp())
    reports = []
    worker.job_finished.connect(reports.append)
    worker.run()
    shutil.rmtree(tmp_project, ignore_errors=True)
    return reports[0]


def write_file(path, size_mb=1, fill=b'A'):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'wb') as f:
        f.write(fill * (size_mb * 1024 * 1024))


def test_basic_verified_copy():
    tmp = tempfile.mkdtemp()
    src = os.path.join(tmp, 'card'); dst = os.path.join(tmp, 'offload')
    write_file(os.path.join(src, 'A001C001.mov'), 2)
    report = run_worker(make_job(tmp, [src], [dst]))
    dest_file = os.path.join(dst, 'A001C001.mov')
    assert report['status'] == 'Completed', report['status']
    assert os.path.getsize(dest_file) == 2 * 1024 * 1024
    assert report['files'][0]['status'] == 'Verified'
    assert report['files'][0]['destinations'][0]['verified'] is True
    shutil.rmtree(tmp)
    print('PASS: basic verified copy')


def test_skip_existing_rerun():
    tmp = tempfile.mkdtemp()
    src = os.path.join(tmp, 'card'); dst = os.path.join(tmp, 'offload')
    write_file(os.path.join(src, 'A001C001.mov'), 1)
    run_worker(make_job(tmp, [src], [dst], skip_existing=True))
    dest_file = os.path.join(dst, 'A001C001.mov')
    first_mtime = os.path.getmtime(dest_file)
    report = run_worker(make_job(tmp, [src], [dst], skip_existing=True))
    assert report['files'][0]['status'] == 'Skipped (exists)', report['files'][0]['status']
    assert os.path.getmtime(dest_file) == first_mtime
    shutil.rmtree(tmp)
    print('PASS: skip_existing leaves intact copies untouched')


def test_skip_existing_partial_dest_recopied():
    tmp = tempfile.mkdtemp()
    src = os.path.join(tmp, 'card'); d1 = os.path.join(tmp, 'd1'); d2 = os.path.join(tmp, 'd2')
    write_file(os.path.join(src, 'clip.mov'), 2)
    write_file(os.path.join(d1, 'clip.mov'), 2)
    write_file(os.path.join(d2, 'clip.mov'), 1, fill=b'B')
    report = run_worker(make_job(tmp, [src], [d1, d2], skip_existing=True))
    dests = {d['path']: d for d in report['files'][0]['destinations']}
    assert os.path.basename(os.path.dirname(dest_file := os.path.join(d2, 'clip.mov'))) == 'd2'
    assert os.path.getsize(os.path.join(d2, 'clip.mov')) == 2 * 1024 * 1024
    written = [d for d in report['files'][0]['destinations'] if d['path'].startswith(d2)]
    assert written[0]['verified'] is True
    assert dests[os.path.join(d1, 'clip.mov')]['status'] == 'Skipped (exists)'
    shutil.rmtree(tmp)
    print('PASS: skip_existing rewrites only incomplete destinations')


def test_cancel_deletes_partials_only():
    tmp = tempfile.mkdtemp()
    src = os.path.join(tmp, 'card'); d1 = os.path.join(tmp, 'd1'); d2 = os.path.join(tmp, 'd2')
    write_file(os.path.join(src, 'a.mov'), 1)
    write_file(os.path.join(src, 'b.mov'), 1)
    write_file(os.path.join(d1, 'a.mov'), 1)
    job = make_job(tmp, [src], [d1, d2], skip_existing=True)
    worker = TransferWorker(job, tempfile.mkdtemp())
    worker.is_cancelled = True
    reports = []
    worker.job_finished.connect(reports.append)
    worker.run()
    assert reports[0]['status'] == 'Cancelled'
    assert os.path.exists(os.path.join(d1, 'a.mov')), 'pre-existing complete file must survive cancel'
    assert not os.path.exists(os.path.join(d2, 'a.mov'))
    shutil.rmtree(tmp)
    print('PASS: cancel preserves complete files, removes partials')


def test_resume_partial_false_conflict():
    tmp = tempfile.mkdtemp()
    src = os.path.join(tmp, 'card'); dst = os.path.join(tmp, 'offload')
    write_file(os.path.join(src, 'a.mov'), 2)
    partial = os.path.join(dst, 'a.mov')
    write_file(partial, 1, fill=b'B')
    report = run_worker(make_job(tmp, [src], [dst], resume_partial=False))
    assert 'conflicting existing file' in report['files'][0]['status']
    assert os.path.getsize(partial) == 1 * 1024 * 1024, 'conflicting file must not be touched'
    shutil.rmtree(tmp)
    print('PASS: resume_partial=False flags conflict without destroying file')


def test_resume_partial_true_cleans_and_recopies():
    tmp = tempfile.mkdtemp()
    src = os.path.join(tmp, 'card'); dst = os.path.join(tmp, 'offload')
    write_file(os.path.join(src, 'a.mov'), 2)
    partial = os.path.join(dst, 'a.mov')
    write_file(partial, 1, fill=b'B')
    report = run_worker(make_job(tmp, [src], [dst], resume_partial=True))
    assert report['files'][0]['status'] == 'Verified', report['files'][0]['status']
    assert report['status'] == 'Completed'
    assert os.path.getsize(partial) == 2 * 1024 * 1024
    shutil.rmtree(tmp)
    print('PASS: resume_partial=True removes partial and re-copies')


def test_eject_flag_only_on_clean_success():
    tmp = tempfile.mkdtemp()
    src = os.path.join(tmp, 'card'); dst = os.path.join(tmp, 'offload')
    write_file(os.path.join(src, 'a.mov'), 1)
    report = run_worker(make_job(tmp, [src], [dst], eject_on_completion=True))
    assert 'ejectable_sources_on_success' not in report or report['ejectable_sources_on_success'] == []
    shutil.rmtree(tmp)
    print('PASS: eject flag emits only real mounts (none here)')


def test_mhl_roundtrip():
    tmp = tempfile.mkdtemp()
    src = os.path.join(tmp, 'card'); dst = os.path.join(tmp, 'offload')
    write_file(os.path.join(src, 'a.mov'), 1)
    report = run_worker(make_job(tmp, [src], [dst]))
    checksum = report['files'][0]['checksum']
    mhl_path = os.path.join(dst, 'test.mhl')
    mhl_content = (
        '<?xml version="1.0" standalone="yes"?>'
        '<hashlist version="1.1" xmlns="http://www.movielabs.com/ASC/MHL/v1.0">'
        f'<hash><file>a.mov</file><size>{1024*1024}</size>'
        f'<xxhash64>{checksum}</xxhash64></hash></hashlist>'
    )
    with open(mhl_path, 'w') as f:
        f.write(mhl_content)
    entries = MHLVerifyWorker._parse_mhl(None, mhl_path)
    assert entries[0][1] == checksum
    shutil.rmtree(tmp)
    print('PASS: MHL roundtrip parse matches transfer checksum')


def _xxh64_of(path, chunk=4 * 1024 * 1024):
    h = xxhash.xxh64()
    with open(path, 'rb') as f:
        while chunk_bytes := f.read(chunk):
            h.update(chunk_bytes)
    return h.hexdigest()


def test_ascmhl_generation_parse_and_verify():
    size = 1 * 1024 * 1024
    gen_name = '0001_card_20260822_120000.ascmhl'
    variants = {
        'namespaced': (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            '<ascmhl xmlns="urn:ASC:MHL:v2.0" version="2.0" hashformat="xxh64">\n'
            ' <creatorinfo><tool>TestTool</tool></creatorinfo>\n'
            ' <processes><process type="generate"><generationnumber>1</generationnumber></process></processes>\n'
            ' <hashes>\n'
            '  <hash><path>a.mov</path><size>{SIZE}</size><hash>{CHECKSUM}</hash></hash>\n'
            ' </hashes>\n'
            '</ascmhl>\n'
        ),
        'attribute_style': (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            '<ascmhl version="2.0">\n'
            ' <creatorinfo/>\n'
            ' <hashes>\n'
            '  <hash xxh64="{CHECKSUM}"><path>a.mov</path><size>{SIZE}</size></hash>\n'
            ' </hashes>\n'
            '</ascmhl>\n'
        ),
    }
    for label, template in variants.items():
        tmp = tempfile.mkdtemp()
        try:
            delivery_root = os.path.join(tmp, 'delivery')
            movie = os.path.join(delivery_root, 'a.mov')
            write_file(movie, 1)
            ascmhl_dir = os.path.join(delivery_root, '.ascmhl')
            os.makedirs(ascmhl_dir)
            checksum = _xxh64_of(movie)
            xml = template.replace('{SIZE}', str(size)).replace('{CHECKSUM}', checksum)
            with open(os.path.join(ascmhl_dir, gen_name), 'w') as f:
                f.write(xml)
            job = Job(id='g2', job_type='mhl_verify', mhl_file=ascmhl_dir,
                      target_dir=delivery_root, status=JobStatus.QUEUED)
            worker = MHLVerifyWorker(job)
            reports = []
            worker.job_finished.connect(reports.append)
            worker.run()
            report = reports[0]
            assert report['status'] == 'Completed', report
            assert report['verified_count'] == 1, report
            assert report['files'][0]['status'] == 'Verified', report['files'][0]
            assert report.get('ascmhl') is True
            assert 'generation_file' in report and report['generation_file'] == gen_name
            assert report['target_dir'] == delivery_root
            print(f'PASS: ASC MHL gen-2 {label} parse + verify')
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
    empty_root = tempfile.mkdtemp()
    try:
        empty_dir = os.path.join(empty_root, '.ascmhl')
        os.makedirs(empty_dir)
        raised = False
        try:
            _parse_ascmhl_dir(empty_dir)
        except ValueError:
            raised = True
        assert raised, 'empty .ascmhl dir must raise ValueError'
        print('PASS: empty .ascmhl folder raises ValueError')
    finally:
        shutil.rmtree(empty_root, ignore_errors=True)


def test_overlap_detection():
    assert paths_overlap('/a/b', '/a/b/c')
    assert paths_overlap('/a/b/c', '/a/b')
    assert paths_overlap('/a/b', '/a/b/')
    assert not paths_overlap('/a/b', '/a/bc')
    conflicts = find_source_dest_conflicts(['/vol/card'], ['/vol/card/offload', '/safe/disk'])
    assert len(conflicts) == 1 and conflicts[0] == ('/vol/card', '/vol/card/offload')
    print('PASS: overlap detection')


def test_template_resolver():
    path = resolve_path_template('{date_yyyymmdd}/{camera_id}_{card_num}', {'project_name': 'P', 'camera_id': 'CAM'}, 7, 'A001')
    parts = path.split('/')
    assert len(parts) == 2 and parts[1] == 'CAM_007', path
    print('PASS: template resolver')


def test_job_model_roundtrip():
    job = Job(id='abc', status=JobStatus.COMPLETED_WITH_ERRORS, sources=['/a'], skip_existing=False)
    d = job.to_dict()
    assert d['status'] == 'Completed with errors'
    restored = Job.from_dict(d)
    assert restored.id == 'abc' and restored.status == JobStatus.COMPLETED_WITH_ERRORS
    assert restored.skip_existing is False
    legacy = Job.from_dict({'id': 'old', 'status': 'Running', 'unknown_legacy_key': 1})
    assert legacy.status == JobStatus.RUNNING
    assert Job.coerce(job) is job
    assert Job.coerce(d).id == 'abc'
    job_roles = Job(id='roles', destination_roles={'/x': 'Primary'})
    restored_roles = Job.from_dict(job_roles.to_dict())
    assert restored_roles.destination_roles == {'/x': 'Primary'}
    print('PASS: Job model roundtrip + legacy dict coercion')


def test_status_labels():
    assert JobStatus.from_label('Completed with errors') is JobStatus.COMPLETED_WITH_ERRORS
    assert JobStatus.from_label('Post-processing') is JobStatus.POST_PROCESSING
    assert JobStatus.from_label('Bogus') is JobStatus.QUEUED
    assert Job().status is JobStatus.QUEUED
    assert Job(status=JobStatus.PROCESSED).to_dict()['status'] == 'Processed'
    print('PASS: status label mapping')


def test_destination_roles_in_report():
    tmp = tempfile.mkdtemp()
    src = os.path.join(tmp, 'card'); d1 = os.path.join(tmp, 'primary'); d2 = os.path.join(tmp, 'secondary')
    write_file(os.path.join(src, 'a.mov'), 1)
    report = run_worker(make_job(tmp, [src], [d1, d2], destination_roles={d1: 'Primary', d2: 'Secondary'}))
    dests = {os.path.dirname(d['path']): d for d in report['files'][0]['destinations']}
    assert dests[d1]['role'] == 'Primary'
    assert dests[d2]['role'] == 'Secondary'
    assert dests[d1]['verified'] is True
    shutil.rmtree(tmp)
    print('PASS: destination roles stamped into report')


if __name__ == '__main__':
    test_basic_verified_copy()
    test_skip_existing_rerun()
    test_skip_existing_partial_dest_recopied()
    test_cancel_deletes_partials_only()
    test_resume_partial_false_conflict()
    test_resume_partial_true_cleans_and_recopies()
    test_eject_flag_only_on_clean_success()
    test_mhl_roundtrip()
    test_ascmhl_generation_parse_and_verify()
    test_overlap_detection()
    test_template_resolver()
    test_job_model_roundtrip()
    test_status_labels()
    test_destination_roles_in_report()
    print('\nALL TESTS PASSED')
