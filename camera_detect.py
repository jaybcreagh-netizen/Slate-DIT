# camera_detect.py
import os
import re

MEDIA_EXTS = ('.mxf', '.mov', '.mp4', '.r3d', '.braw', '.ari', '.arx', '.rmf', '.mjp', '.gpmf', '.insv', '.360')

_ARRI_DIR = re.compile(r'^[ABC]\d{3}_\d{4}-\d{2}-\d{2}_?\d*$', re.IGNORECASE)
_ARRI_REEL = re.compile(r'^([AB]\d{3})R\d{0,2}[A-Z]{0,2}$', re.IGNORECASE)
_RED_VOLUME = re.compile(r'^([A-Z]\d{3})_', re.IGNORECASE)
_SONY_MARKERS = {'private', 'bpav', 'general', 'clip', 'clips'}


def _count_clips(root, max_files=20000):
    count = 0
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if not d.startswith('.')]
        for name in filenames:
            if name.lower().endswith(MEDIA_EXTS):
                count += 1
                if count >= max_files:
                    return count
    return count


def _find_braw_shallow(path, dirs, files):
    """Return (braw_path, parent_dir_name) for first .braw at depth <= 2, else (None, None)."""
    for name in files:
        if name.lower().endswith('.braw'):
            return os.path.join(path, name), os.path.basename(path)
    for d in dirs:
        sub = os.path.join(path, d)
        try:
            for entry in os.listdir(sub):
                if entry.lower().endswith('.braw') and os.path.isfile(os.path.join(sub, entry)):
                    return os.path.join(sub, entry), d
        except OSError:
            continue
    return None, None


def detect_card(path):
    """Returns dict {system, model, reel, clip_count} or None if no media found."""
    if not path or not os.path.isdir(path):
        return None

    volume = os.path.basename(os.path.normpath(os.path.abspath(path)))
    try:
        names = os.listdir(path)
    except OSError:
        return None
    top_dirs = [n for n in names if os.path.isdir(os.path.join(path, n))]
    top_files = [n for n in names if not os.path.isdir(os.path.join(path, n))]
    upper_names = {n.upper() for n in names}

    result = None

    # 1. RED
    rdm_dirs = [d for d in top_dirs if d.lower().endswith('.rdm')]
    r3d_files = [f for f in top_files if f.lower().endswith('.r3d')]
    if rdm_dirs or r3d_files:
        reel = ''
        vol_match = _RED_VOLUME.match(volume)
        if vol_match:
            reel = vol_match.group(1).upper()
        elif rdm_dirs:
            reel = rdm_dirs[0][:-len('.rdm')].split('_')[0].upper()
        result = {'system': 'RED', 'model': '', 'reel': reel}

    # 2. ARRI
    elif any(_ARRI_DIR.match(d) for d in top_dirs) or _ARRI_REEL.match(volume):
        model = 'ALEXA' if 'ALEXA' in upper_names else ''
        reel = ''
        arrir_dir = next((d for d in top_dirs if _ARRI_DIR.match(d)), None)
        if arrir_dir:
            reel = arrir_dir.split('_', 1)[0].upper()
        else:
            m = _ARRI_REEL.match(volume)
            if m:
                reel = m.group(1).upper()
        result = {'system': 'ARRI', 'model': model, 'reel': reel}

    # 3. Blackmagic
    else:
        braw_path, parent = _find_braw_shallow(path, top_dirs, top_files)
        if braw_path is not None:
            reel = parent if parent != volume else ''
            result = {'system': 'Blackmagic', 'model': '', 'reel': reel}

        # 4. Sony
        if result is None and any(n.lower() in _SONY_MARKERS for n in top_dirs):
            result = {'system': 'Sony', 'model': '', 'reel': ''}

        # 5. Canon
        if result is None and any(d.upper() == 'CONTENTS' for d in top_dirs):
            result = {'system': 'Canon', 'model': '', 'reel': ''}

        # 6. DJI
        if result is None and any(d.upper().startswith('DJI') for d in top_dirs):
            result = {'system': 'DJI', 'model': '', 'reel': ''}

    if result is None:
        clip_count = _count_clips(path)
        if clip_count > 0:
            result = {'system': 'Generic', 'model': '', 'reel': ''}
        else:
            return None
    else:
        clip_count = _count_clips(path)

    result['clip_count'] = clip_count
    return result


from PySide6.QtCore import QThread, Signal


class CameraDetectWorker(QThread):
    detected = Signal(str, object)   # (path, result_dict_or_None)

    def __init__(self, path, parent=None):
        super().__init__(parent)
        self.path = path

    def run(self):
        try:
            self.detected.emit(self.path, detect_card(self.path))
        except Exception:
            self.detected.emit(self.path, None)
