import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from camera_detect import detect_card, CameraDetectWorker


def _touch(path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as f:
        f.write('')


def test_red_rdm():
    with tempfile.TemporaryDirectory() as card:
        _touch(os.path.join(card, 'A001_0725.RDM', 'A001_0725_01.rdc', 'A001_0725_0123.r3d'))
        res = detect_card(card)
        assert res is not None and res['system'] == 'RED', res
        assert res['reel'] == 'A001', res
        assert res['clip_count'] >= 1, res
        print('PASS: RED .RDM tree -> reel A001')


def test_red_flat():
    with tempfile.TemporaryDirectory() as card:
        _touch(os.path.join(card, 'B002_0043.r3d'))
        res = detect_card(card)
        assert res is not None and res['system'] == 'RED', res
        assert res['clip_count'] >= 1, res
        print('PASS: RED flat .r3d -> system RED')


def test_arri_dir():
    with tempfile.TemporaryDirectory() as card:
        reel_dir = os.path.join(card, 'A001_2025-03-15_01')
        _touch(os.path.join(reel_dir, 'index.xml'))
        _touch(os.path.join(reel_dir, 'clips', 'A001_2025-03-15_01.mxf'))
        res = detect_card(card)
        assert res is not None and res['system'] == 'ARRI', res
        assert res['reel'] == 'A001', res
        print('PASS: ARRI date-dir -> reel A001')


def test_arri_volume():
    with tempfile.TemporaryDirectory() as tmp:
        mount = os.path.join(tmp, 'A001R2EC')
        _touch(os.path.join(mount, 'clip.mxf'))
        res = detect_card(mount)
        assert res is not None and res['system'] == 'ARRI', res
        assert res['reel'] == 'A001', res
        print('PASS: ARRI volume name A001R2EC -> reel A001')


def test_blackmagic():
    with tempfile.TemporaryDirectory() as card:
        _touch(os.path.join(card, 'reel_01', 'clip.braw'))
        res = detect_card(card)
        assert res is not None and res['system'] == 'Blackmagic', res
        assert res['reel'] == 'reel_01', res
        print('PASS: Blackmagic .braw -> reel reel_01')


def test_sony():
    with tempfile.TemporaryDirectory() as card:
        _touch(os.path.join(card, 'PRIVATE', 'M4ROOT', 'GENERAL', 'index.xml'))
        _touch(os.path.join(card, 'C0001.MP4'))
        res = detect_card(card)
        assert res is not None and res['system'] == 'Sony', res
        assert res['clip_count'] >= 1, res
        print('PASS: Sony PRIVATE + C0001.MP4 -> system Sony')


def test_canon():
    with tempfile.TemporaryDirectory() as card:
        _touch(os.path.join(card, 'CONTENTS', 'CLIPS', 'clip.xml'))
        _touch(os.path.join(card, 'A001.mov'))
        res = detect_card(card)
        assert res is not None and res['system'] == 'Canon', res
        assert res['clip_count'] >= 1, res
        print('PASS: Canon CONTENTS + A001.mov -> system Canon')


def test_dji():
    with tempfile.TemporaryDirectory() as card:
        _touch(os.path.join(card, 'DJI_20250102', 'DJI_0001.mp4'))
        res = detect_card(card)
        assert res is not None and res['system'] == 'DJI', res
        print('PASS: DJI dir -> system DJI')


def test_generic():
    with tempfile.TemporaryDirectory() as card:
        _touch(os.path.join(card, 'video.mov'))
        res = detect_card(card)
        assert res is not None and res['system'] == 'Generic', res
        assert res['clip_count'] == 1, res
        print('PASS: lone video.mov -> Generic, clip_count 1')


def test_empty():
    with tempfile.TemporaryDirectory() as card:
        assert detect_card(card) is None
        print('PASS: empty dir -> None')


def test_nonexistent():
    assert detect_card(os.path.join(tempfile.gettempdir(), 'no_such_card_xyz_123')) is None
    print('PASS: nonexistent path -> None')


def test_worker_signal():
    from PySide6.QtCore import QCoreApplication, QTimer
    app = QCoreApplication.instance() or QCoreApplication([])
    seen = {}

    def on_done(p, r):
        seen['r'] = r
        app.quit()

    with tempfile.TemporaryDirectory() as card:
        _touch(os.path.join(card, 'video.mov'))
        w = CameraDetectWorker(card)
        w.detected.connect(on_done)
        QTimer.singleShot(5000, app.quit)
        w.start()
        app.exec()
        w.wait(5000)
    assert seen.get('r') and seen['r']['system'] == 'Generic', seen
    print('PASS: CameraDetectWorker emits detected(path, result)')


if __name__ == '__main__':
    test_red_rdm()
    test_red_flat()
    test_arri_dir()
    test_arri_volume()
    test_blackmagic()
    test_sony()
    test_canon()
    test_dji()
    test_generic()
    test_empty()
    test_nonexistent()
    test_worker_signal()
    print('ALL CAMERA DETECT TESTS PASSED')
