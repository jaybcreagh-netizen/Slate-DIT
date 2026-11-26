# workers.py
import os
import shutil
import time
import json
import platform
import subprocess
import xxhash
import hashlib
from xml.etree import ElementTree as ET
from datetime import datetime
from fractions import Fraction

import cv2
import psutil
from PySide6.QtCore import QThread, Signal


from PIL import Image as PILImage
import rawpy

from app_logger import get_logger
from app_models import Job
from config import FFMPEG_PATH, FFPROBE_PATH
from utils import check_command, resolve_path_template
import db


def is_video_file(file_path):
    return any(file_path.lower().endswith(ext) for ext in ['.mov', '.mp4', '.mxf', '.avi', '.r3d', '.braw'])


class TransferCancelled(Exception): pass

# --- ScanWorker, EjectWorker, PostProcessWorker are unchanged ---
class ScanWorker(QThread):
    scan_finished = Signal(dict)
    scan_progress = Signal(int, float, str)
    def __init__(self, job_params, parent=None):
        super().__init__(parent)
        self.job_params = job_params
    def run(self):
        sources = self.job_params['sources']
        destinations = self.job_params['destinations']
        all_source_files = {}
        total_size = 0
        resolved_dests = {}
        file_count = 0
        last_emit = 0.0
        for source_path in sources:
            source_name = os.path.basename(source_path.rstrip(os.sep)) or source_path
            for root, _, files in os.walk(source_path):
                for file in files:
                    full_path = os.path.join(root, file)
                    all_source_files[full_path] = source_path
                    try:
                        total_size += os.path.getsize(full_path)
                    except FileNotFoundError:
                        continue
                    file_count += 1
                    now = time.monotonic()
                    if now - last_emit >= 0.2:
                        last_emit = now
                        self.scan_progress.emit(file_count, float(total_size), source_name)
                    resolved_dests[full_path] = []
                    relative_path = os.path.relpath(full_path, source_path)
                    for dest_root in destinations:
                        final_dest_root = dest_root
                        if self.job_params['has_template']:
                            source_folder_name = os.path.basename(source_path.rstrip(os.path.sep))
                            resolved_template_path = resolve_path_template(
                                self.job_params['naming_preset']['template'],
                                self.job_params['naming_preset'],
                                self.job_params['card_counter'],
                                source_folder_name
                            )
                            final_dest_root = os.path.join(dest_root, resolved_template_path)
                        elif self.job_params['create_source_folder']:
                            source_folder_name = os.path.basename(source_path.rstrip(os.path.sep))
                            final_dest_root = os.path.join(dest_root, source_folder_name)
                        resolved_dests[full_path].append(os.path.join(final_dest_root, relative_path))
        self.job_params['all_source_files'] = all_source_files
        self.job_params['total_size'] = total_size
        self.job_params['resolved_dests'] = resolved_dests
        self.scan_finished.emit(self.job_params)

class EjectWorker(QThread):
    ejection_finished = Signal(str, bool)
    def __init__(self, path_to_eject, parent=None):
        super().__init__(parent)
        self.mount_path = path_to_eject
    def run(self):
        try:
            device_path = next((p.device for p in psutil.disk_partitions() if p.mountpoint == self.mount_path), None)
            if not device_path:
                self.ejection_finished.emit(self.mount_path, False)
                return
            system = platform.system()
            if system == "Darwin":
                try:
                    subprocess.run(["diskutil", "eject", device_path], check=True, capture_output=True)
                except subprocess.CalledProcessError:
                    subprocess.run(["diskutil", "unmountDisk", "force", device_path], check=True, capture_output=True)
            elif system == "Linux":
                subprocess.run(["eject", device_path], check=True, capture_output=True)
            elif system == "Windows":
                drive_letter = os.path.splitdrive(self.mount_path)[0]
                command = ["powershell", f"(New-Object -comObject Shell.Application).Namespace(17).ParseName('{drive_letter}').InvokeVerb('Eject')"]
                subprocess.run(command, check=True, capture_output=True)
            else:
                self.ejection_finished.emit(self.mount_path, False)
                return
            self.ejection_finished.emit(self.mount_path, True)
        except Exception:
            self.ejection_finished.emit(self.mount_path, False)

class PostProcessWorker(QThread):
    progress = Signal(int, int, str)
    file_processed = Signal(str, str, dict)
    job_processed = Signal(str)
    def __init__(self, job, project_path, parent=None):
        super().__init__(parent)
        self.job = Job.coerce(job)
        self.project_path = project_path
        self._ffprobe_available = check_command(FFPROBE_PATH)
        self._ffmpeg_available = check_command(FFMPEG_PATH)
    def run(self):
        if not self.job or not self.job.report or 'files' not in self.job.report:
            if self.job:
                self.job_processed.emit(self.job.id)
            return
        files_to_process = self.job.report['files']
        total_files = len(files_to_process)
        job_id = self.job.id
        for i, file_info in enumerate(files_to_process):
            self.progress.emit(i + 1, total_files, os.path.basename(file_info['source']))
            updates = {}
            verified_dest = next((d['path'] for d in file_info['destinations'] if d.get('verified')), None)
            if not verified_dest:
                continue
            if self._is_video_file(file_info['source']):
                if self._ffprobe_available:
                    updates['metadata'] = self._get_video_metadata(verified_dest)
                updates['thumbnail'] = self._create_video_thumbnail_robust(verified_dest)
            elif self._is_image_file(file_info['source']):
                updates['thumbnail'] = self._create_image_thumbnail(verified_dest)
            if updates:
                self.file_processed.emit(job_id, file_info['source'], updates)
        self.job_processed.emit(job_id)
    def _is_video_file(self, file_path):
        return is_video_file(file_path)
    def _is_image_file(self, file_path):
        return any(file_path.lower().endswith(ext) for ext in ['.jpg', '.jpeg', '.tif', '.tiff', '.png', '.dng', '.cr2', '.cr3', '.nef', '.arw', '.rw2'])
    def _get_video_metadata(self, file_path):
        try:
            creationflags = subprocess.CREATE_NO_WINDOW if platform.system() == "Windows" else 0
            cmd = [FFPROBE_PATH, "-v", "quiet", "-print_format", "json", "-show_format", "-show_streams", file_path]
            result = subprocess.run(cmd, capture_output=True, text=True, check=True, creationflags=creationflags)
            metadata = json.loads(result.stdout)
            video_stream = next((s for s in metadata.get('streams', []) if s.get('codec_type') == 'video'), None)
            if not video_stream: return {}
            try:
                fps_value = float(Fraction(video_stream.get('r_frame_rate', '0/1')))
            except (ValueError, ZeroDivisionError):
                fps_value = 0.0
            return {"format": metadata.get('format', {}).get('format_long_name', 'N/A'),
                    "codec": video_stream.get('codec_long_name', 'N/A'),
                    "resolution": f"{video_stream.get('width')}x{video_stream.get('height')}",
                    "fps": fps_value,
                    "duration": f"{float(video_stream.get('duration', 0)):.2f}s"}
        except Exception: return {}
    def _create_video_thumbnail_robust(self, video_path, thumb_size=(160, 90)):
        thumb_path = self._get_thumb_path(video_path)
        if os.path.exists(thumb_path): return thumb_path
        try:
            cap = cv2.VideoCapture(video_path)
            if cap.isOpened():
                frame_count = cap.get(cv2.CAP_PROP_FRAME_COUNT)
                frame_pos = int(frame_count * 0.1) if frame_count > 0 else 0
                cap.set(cv2.CAP_PROP_POS_FRAMES, frame_pos)
                ret, frame = cap.read()
                if ret:
                    resized_frame = cv2.resize(frame, thumb_size, interpolation=cv2.INTER_AREA)
                    cv2.imwrite(thumb_path, resized_frame)
                    cap.release()
                    return thumb_path
            cap.release()
        except Exception: pass
        if self._ffmpeg_available:
            try:
                creationflags = subprocess.CREATE_NO_WINDOW if platform.system() == "Windows" else 0
                cmd = [ FFMPEG_PATH, '-y', '-i', video_path, '-vf', f'scale={thumb_size[0]}:{thumb_size[1]}:force_original_aspect_ratio=decrease,pad={thumb_size[0]}:{thumb_size[1]}:(ow-iw)/2:(oh-ih)/2', '-ss', '00:00:01', '-vframes', '1', thumb_path ]
                subprocess.run(cmd, check=True, capture_output=True, creationflags=creationflags)
                return thumb_path if os.path.exists(thumb_path) else None
            except Exception: return None
        return None
    def _create_image_thumbnail(self, image_path, thumb_size=(160, 160)):
        thumb_path = self._get_thumb_path(image_path)
        if os.path.exists(thumb_path): return thumb_path
        try:
            img = None
            is_raw = any(image_path.lower().endswith(ext) for ext in ['.dng', '.cr2', '.cr3', '.nef', '.arw', '.rw2'])
            if is_raw:
                with rawpy.imread(image_path) as raw:
                    rgb = raw.postprocess(use_camera_wb=True, no_auto_bright=True)
                img = PILImage.fromarray(rgb)
            else:
                img = PILImage.open(image_path)
            img.thumbnail(thumb_size, PILImage.Resampling.LANCZOS)
            if img.mode not in ('RGB', 'RGBA'):
                img = img.convert('RGB')
            img.save(thumb_path, 'JPEG', quality=85)
            return thumb_path
        except Exception as e:
            get_logger().warning(f"Could not create thumbnail for {image_path}: {e}")
            return None
    def _get_thumb_path(self, file_path):
        temp_dir = os.path.join(self.project_path, ".dit_project", "thumbnails")
        os.makedirs(temp_dir, exist_ok=True)
        thumb_name = f"{os.path.basename(file_path)}_{xxhash.xxh64(file_path.encode()).hexdigest()}.jpg"
        return os.path.join(temp_dir, thumb_name)

# --- START REFACTOR: Simultaneous Hashing Implementation ---
class TransferWorker(QThread):
    # Seconds between live progress updates while a file is being copied or verified.
    PROGRESS_INTERVAL = 0.1
    progress = Signal(str, float, float, int)
    file_progress = Signal(int, str, str, float)
    job_finished = Signal(dict)
    error = Signal(str, str)
    def __init__(self, job, project_path, parent=None):
        super().__init__(parent)
        self.job = Job.coerce(job); self.project_path = project_path
        self.is_paused = False; self.is_cancelled = False
        self.CHUNK_SIZE = 4 * 1024 * 1024
        self._last_progress_emit = 0.0

    def run(self):
        checksum_method = self.job.checksum_method
        verification_mode = self.job.verification_mode
        report_data = {
            'job_id': self.job.id, 'start_time': datetime.now(), 
            'sources': self.job.sources, 'destinations': self.job.destinations,
            'checksum_method': checksum_method, 'files': [],
            'status': 'Completed', 'total_size': self.job.report['total_size'], 'errors': []
        }
        
        total_bytes_processed_in_job = 0
        job_start_time = time.monotonic()
        self._last_progress_emit = 0.0

        def emit_job_progress(bytes_done):
            elapsed_time = time.monotonic() - job_start_time
            speed_mbps = (bytes_done / (1024*1024)) / elapsed_time if elapsed_time > 0 else 0
            bytes_remaining = report_data['total_size'] - bytes_done
            eta_seconds = bytes_remaining / (speed_mbps * 1024 * 1024) if speed_mbps > 0 else -1
            self.progress.emit(self.job['id'], bytes_done, speed_mbps, int(eta_seconds))

        def pass_reporter(file_size, pass_index, pass_count, label=None, path=None):
            # A file is read once per pass (copy, then one read-back per destination
            # when verifying). Each pass counts for an equal share of the file's size,
            # so the queue total stays "bytes of source media".
            def report(pass_bytes):
                now = time.monotonic()
                if now - self._last_progress_emit < self.PROGRESS_INTERVAL:
                    return
                self._last_progress_emit = now
                if label:
                    percent = int((pass_bytes / file_size) * 100) if file_size > 0 else 100
                    self.file_progress.emit(percent, label, path, 0.0)
                done_in_file = (pass_index * file_size + pass_bytes) / pass_count
                emit_job_progress(total_bytes_processed_in_job + done_in_file)
            return report

        destination_roles = self.job.destination_roles or {}

        def _role_for(path):
            best = ''
            best_len = -1
            for root, role in destination_roles.items():
                base = root.rstrip(os.sep)
                if path == base or path.startswith(base + os.sep):
                    if len(base) > best_len:
                        best_len = len(base)
                        best = role
            return best

        for source_file_path in self.job.resolved_dests:
            # --- Main control loop for each file ---
            base_source_path = None
            for sp in sorted(self.job.sources, key=len, reverse=True):
                if source_file_path == sp or source_file_path.startswith(sp.rstrip(os.sep) + os.sep):
                    base_source_path = sp
                    break
            file_info = {
                'source': source_file_path, 'destinations': [], 'status': 'Failed',
                'checksum': '', 'custom_metadata': self.job.metadata.get(base_source_path, {})
            }
            dests_to_write = []

            try:
                while self.is_paused:
                    time.sleep(0.5)
                if self.is_cancelled:
                    raise TransferCancelled()

                file_size = os.path.getsize(source_file_path)
                file_info['size'] = file_size
                dest_paths = self.job['resolved_dests'][source_file_path]

                if self.job.get('skip_existing') and all(os.path.exists(d) and os.path.getsize(d) == file_size for d in dest_paths):
                    file_info['status'] = 'Skipped (exists)'
                    for d in dest_paths:
                        file_info['destinations'].append({'path': d, 'verified': False, 'status': 'Skipped (exists)', 'role': _role_for(d)})
                    report_data['files'].append(file_info)
                    total_bytes_processed_in_job += file_size
                    emit_job_progress(total_bytes_processed_in_job)
                    continue

                conflicting_dest = None
                for dest_path in dest_paths:
                    if not os.path.exists(dest_path) or os.path.getsize(dest_path) == file_size:
                        continue
                    if self.job.get('resume_partial'):
                        try:
                            os.remove(dest_path)
                        except OSError:
                            pass
                    else:
                        conflicting_dest = dest_path
                        break
                if conflicting_dest is not None:
                    file_info['status'] = f'Error: conflicting existing file: {os.path.basename(conflicting_dest)}'
                    report_data['files'].append(file_info)
                    error_str = f"Conflicting existing file at destination: {conflicting_dest}"
                    report_data['errors'].append(error_str)
                    self.error.emit(error_str, self.job['id'])
                    total_bytes_processed_in_job += file_size
                    emit_job_progress(total_bytes_processed_in_job)
                    continue

                if self.job.get('skip_existing'):
                    already_complete = [d for d in dest_paths if os.path.exists(d) and os.path.getsize(d) == file_size]
                else:
                    already_complete = []
                dests_to_write = [d for d in dest_paths if d not in already_complete]

                # --- Core Logic Change ---
                source_hash = None
                hasher = None
                if verification_mode == "full":
                    pass_count = 1 + len(dests_to_write)
                    self.file_progress.emit(0, "Copying & Hashing...", source_file_path, 0.0)
                    hasher = xxhash.xxh64() if checksum_method == "xxHash (Fast)" else hashlib.md5()

                    # This single call now does the copy and calculates the source hash simultaneously
                    self._copy_and_hash_file(source_file_path, dests_to_write, hasher,
                                             on_bytes=pass_reporter(file_size, 0, pass_count))
                    source_hash = hasher.hexdigest()
                    try:
                        db.cache_put_hash(source_file_path, os.path.getsize(source_file_path), os.path.getmtime(source_file_path), 'xxhash64' if checksum_method == 'xxHash (Fast)' else 'md5', source_hash)
                    except Exception:
                        pass
                    file_info['checksum'] = source_hash
                else:
                    # If not verifying by hash, just do a simple copy.
                    pass_count = max(1, len(dests_to_write))
                    self.file_progress.emit(0, "Copying...", source_file_path, 0.0)
                    for copy_index, dest_path in enumerate(dests_to_write):
                        # Pass None for hasher
                        self._copy_and_hash_file(source_file_path, [dest_path], None,
                                                 on_bytes=pass_reporter(file_size, copy_index, pass_count))

                # --- Verification Logic (Largely Unchanged) ---
                verified_all_dests = True
                for dest_index, dest_path in enumerate(dests_to_write):
                    dest_info = {'path': dest_path, 'verified': False}
                    dest_info['role'] = _role_for(dest_path)
                    if not os.path.exists(dest_path) or file_size != os.path.getsize(dest_path):
                        verified_all_dests = False
                        dest_info['status'] = "Size Mismatch or Missing"
                    elif verification_mode == "none":
                        dest_info['status'] = "Unverified"
                    elif verification_mode == "size":
                        dest_info['verified'] = True
                        dest_info['status'] = "Verified (Size Only)"
                    elif verification_mode == "full":
                        self.file_progress.emit(0, "Verifying...", dest_path, 0.0)
                        dest_hash = self._calculate_hash(
                            dest_path, checksum_method,
                            on_bytes=pass_reporter(file_size, 1 + dest_index, pass_count, "Verifying...", dest_path))
                        if source_hash == dest_hash:
                            dest_info['verified'] = True
                        else:
                            verified_all_dests = False
                            dest_info['status'] = "Verification FAILED"
                    file_info['destinations'].append(dest_info)

                for d in already_complete:
                    file_info['destinations'].append({'path': d, 'verified': False, 'status': 'Skipped (exists)', 'role': _role_for(d)})

                if verified_all_dests:
                    file_info['status'] = 'Verified'
                report_data['files'].append(file_info)

            except TransferCancelled:
                for dest_path in dests_to_write:
                    try:
                        if os.path.exists(dest_path): os.remove(dest_path)
                    except OSError: pass
                report_data['status'] = 'Cancelled'
                self.job_finished.emit(report_data)
                return
            except Exception as e:
                error_str = f"Error processing {os.path.basename(source_file_path)}: {e}"
                for dest_path in dests_to_write:
                    try:
                        if os.path.exists(dest_path): os.remove(dest_path)
                    except OSError: pass
                file_info['status'] = f'Error: {e}'; report_data['files'].append(file_info)
                report_data['errors'].append(error_str)
                self.error.emit(error_str, self.job['id'])

            total_bytes_processed_in_job += file_info.get('size', 0)
            emit_job_progress(total_bytes_processed_in_job)

        if report_data['errors']:
            report_data['status'] = 'Completed with errors'
        if not report_data['errors'] and self.job.get('eject_on_completion'):
            report_data['ejectable_sources_on_success'] = [s for s in self.job['sources'] if os.path.ismount(s)]
        report_data['end_time'] = datetime.now()
        self.job_finished.emit(report_data)

    def _copy_and_hash_file(self, src_path, dest_paths, hasher, on_bytes=None):
        """
        Reads the source file once, updating the hasher and writing to all
        destination files simultaneously. on_bytes(copied_bytes) is called
        after every chunk so the job can report progress inside a file.
        """
        src_size = os.path.getsize(src_path)
        copied_bytes = 0
        last_emit = 0.0
        
        # Open all file handles at once
        dest_files = []
        try:
            for dest_path in dest_paths:
                os.makedirs(os.path.dirname(dest_path), exist_ok=True)
                dest_files.append(open(dest_path, 'wb'))
            
            with open(src_path, 'rb') as fsrc:
                while True:
                    while self.is_paused: time.sleep(0.5)
                    if self.is_cancelled: raise TransferCancelled()
                    
                    buf = fsrc.read(self.CHUNK_SIZE)
                    if not buf:
                        break
                    
                    # Update hash if a hasher object was provided
                    if hasher:
                        hasher.update(buf)
                    
                    # Write the same buffer to all open destination files
                    for fdst in dest_files:
                        fdst.write(buf)

                    copied_bytes += len(buf)
                    percent = int((copied_bytes / src_size) * 100) if src_size > 0 else 100
                    now = time.monotonic()
                    if now - last_emit >= 0.1:
                        last_emit = now
                        self.file_progress.emit(percent, "Copying...", src_path, 0)
                    if on_bytes:
                        on_bytes(copied_bytes)
                self.file_progress.emit(100, "Copying...", src_path, 0)
        
        finally:
            # Ensure all destination files are closed
            for fdst in dest_files:
                try:
                    fdst.flush()
                    os.fsync(fdst.fileno())
                except OSError:
                    pass
                fdst.close()

        # Copy file metadata (timestamps, etc.) after closing
        for dest_path in dest_paths:
            if os.path.exists(dest_path):
                shutil.copystat(src_path, dest_path)

    def _hash_file(self, file_path, method, on_bytes=None):
        hasher = xxhash.xxh64() if method in ('xxHash (Fast)', 'xxhash64') else hashlib.md5()
        read_bytes = 0
        with open(file_path, 'rb') as f:
            while chunk := f.read(self.CHUNK_SIZE):
                hasher.update(chunk)
                if on_bytes:
                    read_bytes += len(chunk)
                    on_bytes(read_bytes)
        return hasher.hexdigest()

    def _calculate_hash(self, file_path, method, on_bytes=None):
        try:
            stat = os.stat(file_path)
            hash_type = 'xxhash64' if method in ('xxHash (Fast)', 'xxhash64') else 'md5'
            cached = None
            try:
                cached = db.cache_get_hash(file_path, stat.st_size, stat.st_mtime, hash_type)
            except Exception:
                cached = None
            if cached:
                return cached
            digest = self._hash_file(file_path, method, on_bytes)
            try:
                db.cache_put_hash(file_path, stat.st_size, stat.st_mtime, hash_type, digest)
            except Exception:
                pass
            return digest
        except OSError:
            return self._hash_file(file_path, method, on_bytes)

    def pause(self): self.is_paused = True
    def resume(self): self.is_paused = False
    def cancel(self): self.is_cancelled = True; self.is_paused = False
# --- END REFACTOR ---

# ... (MHLVerifyWorker and ReportWorker are unchanged)
def _parse_ascmhl_dir(ascmhl_dir):
    generations = sorted(f for f in os.listdir(ascmhl_dir) if f.lower().endswith('.ascmhl'))
    if not generations:
        raise ValueError(f"No generation files found in {ascmhl_dir}")
    latest = generations[-1]
    tree = ET.parse(os.path.join(ascmhl_dir, latest))
    root = tree.getroot()
    def local(tag): return tag.split('}')[-1]
    HASH_CHILD_PRIORITY = ('xxh64', 'xxhash64', 'md5', 'sha1', 'c4id')
    entries = []
    for elem in root.iter():
        if local(elem.tag) != 'hash':
            continue
        children = {}
        for child in elem:
            children.setdefault(local(child.tag), child)
        path_el = children.get('path')
        if path_el is None or not (path_el.text or '').strip():
            file_fallback = children.get('file')
            if file_fallback is not None and (file_fallback.text or '').strip():
                path_el = file_fallback
        size_el = children.get('size')
        hash_val, hash_type = None, None
        for name in HASH_CHILD_PRIORITY:
            el = children.get(name)
            if el is not None and (el.text or '').strip():
                hash_val, hash_type = el.text.strip(), 'xxhash64' if name in ('xxh64', 'xxhash64') else name
                break
        if hash_val is None:
            for attr, val in elem.attrib.items():
                a = attr.split('}')[-1].lower()
                if val and any(k in a for k in ('xxh64', 'hash')) and a not in ('hashformat', 'hashstandard'):
                    hash_val = val.strip()
                    hash_type = 'xxhash64' if 'xxh' in a else (a if a in ('md5', 'sha1') else 'xxhash64')
                    break
        if hash_val is None:
            generic_hash_el = children.get('hash')
            if generic_hash_el is not None and (generic_hash_el.text or '').strip():
                hash_val = generic_hash_el.text.strip()
                fmt = ''
                for attr, val in root.attrib.items():
                    if attr.split('}')[-1].lower() == 'hashformat':
                        fmt = (val or '').strip().lower()
                        break
                hash_type = 'xxhash64' if fmt in ('', 'xxh64', 'xxhash64') else fmt
        if path_el is not None and (path_el.text or '').strip() and hash_val and size_el is not None and (size_el.text or '').strip():
            entries.append((path_el.text.strip(), hash_val, hash_type, int(float(size_el.text))))
    if not entries:
        raise ValueError(f"No hash entries found in ASC MHL generation file: {latest}")
    return latest, entries


class MHLVerifyWorker(QThread):
    progress = Signal(int, str, float, int)
    file_progress = Signal(int, str, str, float)
    job_finished = Signal(dict)
    error = Signal(str, str)
    def __init__(self, job, parent=None):
        super().__init__(parent)
        self.job = job
        self.is_paused = False
        self.is_cancelled = False
        self.CHUNK_SIZE = 8 * 1024 * 1024
    def run(self):
        mhl_file_path = self.job['mhl_file']
        report_data = {'job_id': self.job['id'], 'start_time': datetime.now(),
                       'mhl_file': mhl_file_path, 'target_dir': self.job['target_dir'],
                       'files': [], 'status': 'Completed', 'errors': [],
                       'verified_count': 0, 'failed_count': 0, 'missing_count': 0}
        target_dir = report_data['target_dir']
        try:
            if os.path.isdir(mhl_file_path):
                self.progress.emit(-1, "Parsing ASC MHL generations...", 0.0, -1)
                report_data['ascmhl'] = True
                target_dir = self.job.target_dir or os.path.dirname(os.path.abspath(mhl_file_path))
                generation_file, files_to_verify = _parse_ascmhl_dir(mhl_file_path)
                report_data['generation_file'] = generation_file
                report_data['target_dir'] = target_dir
            else:
                self.progress.emit(-1, "Parsing MHL file...", 0.0, -1)
                files_to_verify = self._parse_mhl(mhl_file_path)
            total_files = len(files_to_verify)
            for i, file_info in enumerate(files_to_verify):
                while self.is_paused:
                    if self.is_cancelled: break
                    time.sleep(0.5)
                if self.is_cancelled:
                    report_data['status'] = 'Cancelled'
                    self.job_finished.emit(report_data)
                    return
                relative_path, expected_hash, hash_type, size = file_info
                if os.path.isabs(relative_path):
                    full_path = relative_path
                    report_data.setdefault('warnings', []).append(f"Absolute path in manifest: {relative_path}")
                else:
                    full_path = os.path.join(target_dir, relative_path)
                file_report = {'path': full_path, 'expected_hash': expected_hash, 'hash_type': hash_type}
                if not os.path.exists(full_path):
                    file_report['status'] = 'Missing'
                    report_data['missing_count'] += 1
                else:
                    self.file_progress.emit(0, f"Verifying {os.path.basename(full_path)}...", full_path, 0.0)
                    actual_hash = self._calculate_hash(full_path, hash_type)
                    if actual_hash == expected_hash:
                        file_report['status'] = 'Verified'
                        report_data['verified_count'] += 1
                    else:
                        file_report['status'] = 'FAILED'
                        file_report['actual_hash'] = actual_hash
                        report_data['failed_count'] += 1
                report_data['files'].append(file_report)
                progress_percent = int(((i + 1) / total_files) * 100) if total_files > 0 else 100
                progress_text = f"Verified file {i + 1} of {total_files}"
                self.progress.emit(progress_percent, progress_text, 0.0, -1)
        except Exception as e:
            error_msg = f"A critical error occurred: {e}"
            report_data['status'] = 'Failed'
            report_data['errors'].append(error_msg)
            self.error.emit(error_msg, self.job['id'])
        if report_data['failed_count'] > 0 or report_data['missing_count'] > 0:
            report_data['status'] = 'Completed with issues'
        report_data['end_time'] = datetime.now()
        self.job_finished.emit(report_data)
    def _parse_mhl(self, file_path):
        files = []
        tree = ET.parse(file_path)
        root = tree.getroot()
        def local(tag): return tag.split('}')[-1]
        hash_elements = [el for el in root.iter() if local(el.tag) == 'hash']
        for hash_elem in hash_elements:
            children = {local(child.tag): child for child in hash_elem}
            file_path_elem = children.get('file')
            size_elem = children.get('size')
            hash_val, hash_type = None, None
            if 'xxhash64' in children:
                hash_val, hash_type = children['xxhash64'].text, 'xxhash64'
            elif 'md5' in children:
                hash_val, hash_type = children['md5'].text, 'md5'
            if file_path_elem is not None and file_path_elem.text and hash_val and size_elem is not None and size_elem.text:
                files.append((file_path_elem.text, hash_val, hash_type, int(size_elem.text)))
        if not files:
            raise ValueError(f"No hash entries found in MHL file: {file_path}")
        return files
    def _calculate_hash(self, file_path, method):
        try:
            stat = os.stat(file_path)
            hash_type = 'xxhash64' if method in ('xxHash (Fast)', 'xxhash64') else 'md5'
            cached = None
            try:
                cached = db.cache_get_hash(file_path, stat.st_size, stat.st_mtime, hash_type)
            except Exception:
                cached = None
            if cached:
                return cached
            hasher = xxhash.xxh64() if method in ('xxHash (Fast)', 'xxhash64') else hashlib.md5()
            with open(file_path, 'rb') as f:
                while chunk := f.read(self.CHUNK_SIZE):
                    hasher.update(chunk)
            digest = hasher.hexdigest()
            try:
                db.cache_put_hash(file_path, stat.st_size, stat.st_mtime, hash_type, digest)
            except Exception:
                pass
            return digest
        except OSError:
            hasher = xxhash.xxh64() if method in ('xxHash (Fast)', 'xxhash64') else hashlib.md5()
            with open(file_path, 'rb') as f:
                while chunk := f.read(self.CHUNK_SIZE):
                    hasher.update(chunk)
            return hasher.hexdigest()
    def pause(self): self.is_paused = True
    def resume(self): self.is_paused = False
    def cancel(self): self.is_cancelled = True; self.is_paused = False

class ReportWorker(QThread):
    done = Signal(bool, str, str)
    def __init__(self, report_generator_func, report_data, file_path, parent=None):
        super().__init__(parent)
        self.report_generator_func = report_generator_func
        self.report_data = report_data
        self.file_path = file_path
    def run(self):
        try:
            self.report_generator_func(self.report_data, self.file_path)
            self.done.emit(True, self.file_path, "")
        except Exception as e:
            self.done.emit(False, self.file_path, str(e))