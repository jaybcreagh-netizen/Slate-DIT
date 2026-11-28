# job_manager.py
import math
import os
import time
import queue
from datetime import datetime
from collections import deque
from PySide6.QtCore import QObject, Signal
from PySide6.QtWidgets import QMessageBox

import db
from app_log import log
from copy_engine import find_path_conflict
from keep_awake import KeepAwake
from workers import TransferWorker, PostProcessWorker, MHLVerifyWorker, ScanWorker, resolve_dest_roots

# Signal ETA arguments are C ints; a stalled drive must not overflow them.
MAX_ETA_SECONDS = 2**31 - 1

# Keys that only mean something while Slate is running; never saved.
RUNTIME_KEYS = ("file_queue", "all_source_files", "resolved_dests", "abort_reason")

# File statuses that mean every copy of the file is good.
GOOD_FILE_STATUSES = ('Verified', 'Copied (Unverified)')


def saveable(job):
    """A copy of the job without the parts that only exist while it runs."""
    return {k: v for k, v in job.items() if k not in RUNTIME_KEYS}


def failed_files(job):
    """The files of a finished copy job that did not end up safely copied."""
    return [f for f in (job.get('report') or {}).get('files', [])
            if f.get('source') and f.get('status') not in GOOD_FILE_STATUSES]


def _dest_roots_from_report(job):
    """For jobs saved before Slate recorded their folders: work them out from the copied files."""
    roots = {}
    destinations = job.get('destinations') or []
    for f in (job.get('report') or {}).get('files', []):
        source = next((s for s in job.get('sources', [])
                       if f.get('source', '').startswith(s.rstrip(os.sep) + os.sep)), None)
        paths = [d.get('path') for d in f.get('destinations', [])]
        if not source or source in roots or len(paths) != len(destinations) or not all(paths):
            continue
        relative = os.path.relpath(f['source'], source)
        if all(p.endswith(os.sep + relative) for p in paths):
            roots[source] = [p[:-len(relative) - 1] for p in paths]
    return roots


def _dest_roots_from_resolved(job):
    """Journal rows from older versions saved every file's destinations instead of the folders."""
    roots = {}
    destinations = job.get('destinations') or []
    for file_path, paths in (job.get('resolved_dests') or {}).items():
        source = next((s for s in job.get('sources', []) if file_path.startswith(s.rstrip(os.sep) + os.sep)), None)
        if not source or source in roots or len(paths) != len(destinations):
            continue
        relative = os.path.relpath(file_path, source)
        if all(p.endswith(os.sep + relative) for p in paths):
            roots[source] = [p[:-len(relative) - 1] for p in paths]
    return roots


class JobManager(QObject):
    job_list_changed = Signal()
    queue_state_changed = Signal(bool, list)

    overall_progress_updated = Signal(int, str, float, int)
    job_file_progress_updated = Signal(str, int, str, str, float)

    post_process_status_updated = Signal(str)
    ejection_requested = Signal(list)
    play_sound = Signal(str)
    mhl_verify_report_ready = Signal(dict)
    copy_problems_found = Signal(dict)
    job_record_changed = Signal()  # a job finished: time to save the project

    def __init__(self, window):
        super().__init__()
        self.window = window
        self.job_queue = []
        self.completed_jobs = []
        self.post_process_queue = []
        self.active_workers = []
        self.scan_workers = []
        self.max_concurrent_jobs = 1
        self.is_running = False
        self.is_paused = False
        self.current_queue_had_errors = False
        self.keep_awake = KeepAwake()

        self.total_queue_size = 0
        self.queue_job_sizes = {}
        self.total_bytes_processed_in_queue = 0
        self.queue_start_time = 0
        self.active_job_progress = {}

        # --- NEW: Attributes for rolling average speed calculation ---
        self.speed_history = deque(maxlen=20) # Store last 20 data points (time, bytes)
        self.last_progress_update_time = 0

    # --- The job journal (slate.db) -----------------------------------------
    # Every copy job is written down when it is added and again when it ends,
    # so if Slate is killed part way, the next launch can offer to finish it.
    # A problem with the journal must never stop a copy, so errors are logged only.

    def _project_path(self):
        return getattr(self.window, 'project_path', None)

    def _journal(self, action, *args, **kwargs):
        project = self._project_path()
        if not project:
            return None
        try:
            return getattr(db, action)(*args, project, **kwargs)
        except Exception as e:
            log.warning("Job journal (%s) failed: %s", action, e)
            return None

    def _record_job(self, job):
        if job.get("job_type", "copy") == "copy":
            self._journal('upsert_job', saveable(job))

    def _record_status(self, job, report=None):
        if job.get("job_type", "copy") == "copy":
            # update_job_status(job_uid, status, project_path, report=None)
            self._journal('update_job_status', job['id'], job['status'], report=report)

    @property
    def scan_worker(self):
        """The newest scan, for callers that only care whether one is running."""
        return self.scan_workers[-1] if self.scan_workers else None

    def _scanning(self):
        return any(w.isRunning() for w in self.scan_workers)

    def _new_job_id(self):
        return f"Job_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{len(self.get_all_jobs()) + 1}"

    def create_job_from_ui(self):
        # One scan at a time; the copy itself starts while the scan is still running.
        if self._scanning():
            return

        sources = self.window.source_frame.path_list.get_all_paths()
        destinations = self.window.dest_frame.path_list.get_all_paths()

        if not sources or not destinations:
            QMessageBox.warning(self.window, "Missing Paths", "Please add at least one source and one destination.")
            return

        conflict = find_path_conflict(sources, destinations)
        if conflict:
            QMessageBox.warning(self.window, "Check Your Folders", conflict + " Please choose a different destination.")
            return

        path_list = self.window.dest_frame.path_list
        job_params = {
            "sources": sources,
            "destinations": destinations,
            "naming_preset": self.window.naming_preset,
            "card_counter": self.window.card_counter,
            "has_template": bool(self.window.naming_preset.get("template")),
            "create_source_folder": self.window.create_source_folder_checkbox.isChecked(),
            "checksum_method": self.window.checksum_combo.currentText(),
            "eject_on_completion": self.window.eject_checkbox.isChecked(),
            "metadata": self.window.source_metadata,
            "verification_mode": self.window.global_settings.get("verification_mode", "full"),
            "defer_post_process": self.window.global_settings.get("defer_post_process", False)
        }
        job = {
            "id": self._new_job_id(),
            "sources": sources,
            "destinations": destinations,
            "dest_roots": resolve_dest_roots(job_params),
            "destination_roles": path_list.get_roles() if hasattr(path_list, 'get_roles') else {},
            "checksum_method": job_params['checksum_method'],
            "status": "Scanning",
            "eject_on_completion": job_params['eject_on_completion'],
            "author": self.window.global_settings.get("dit_name") or None,
            "metadata": job_params['metadata'],
            "verification_mode": job_params['verification_mode'],
            "defer_post_process": job_params['defer_post_process'],
            "report": {"total_size": 0},  # grows as the scan finds files
        }
        self._scan_and_queue(job)
        self.window.card_counter += 1

        # Adding a job starts the queue: the copy begins while the card is still being scanned.
        if not self.is_running:
            self.start_or_pause_queue()

    def _scan_and_queue(self, job, only_files=None):
        """Starts the scan that feeds `job` its files, and puts the job in the queue."""
        file_queue = queue.Queue()
        job['file_queue'] = file_queue
        job_params = {
            "sources": job['sources'],
            "destinations": job['destinations'],
            "dest_roots": job['dest_roots'],
            "only_files": only_files,
        }
        scan = ScanWorker(job_params, file_queue)
        scan.job = job
        scan.scan_progress.connect(lambda f, s, name: self.on_scan_progress(job, f, s, name))
        scan.scan_finished.connect(lambda params: self.on_scan_finished_update_job(job, params))
        scan.finished.connect(lambda w=scan: self.scan_workers.remove(w) if w in self.scan_workers else None)
        self.scan_workers.append(scan)
        self.add_job_to_queue(job)
        scan.start()

    def _track_queue_size(self, job, size):
        # The bar's 100% is the size of every copy job in this run of the queue.
        # Jobs are scanned while they copy, so their sizes grow as the scan goes.
        if self.is_running and job.get("job_type", "copy") == "copy":
            self.queue_job_sizes[job['id']] = size
            self.total_queue_size = sum(self.queue_job_sizes.values())

    def on_scan_progress(self, job, files_found, current_total_size, source_name=""):
        if 'report' in job:
            job['report']['total_size'] = current_total_size
        self._track_queue_size(job, current_total_size)
        if hasattr(self.window, 'on_scan_progress'):
            self.window.on_scan_progress(files_found, current_total_size, source_name)

    def on_scan_finished_update_job(self, job, job_params):
        # Update the job record with final scan details (for report/restart)
        if job['status'] in ("Scanning", "Queued", "Running"):
            job['report']['total_size'] = job_params['total_size']
            self._track_queue_size(job, job_params['total_size'])

        # If the job hasn't started yet (unlikely if queue is running), update status
        if job['status'] == "Scanning":
            job['status'] = "Queued"

        if hasattr(self.window, 'clear_scan_status'):
            self.window.clear_scan_status()
        self.job_list_changed.emit()

    def set_max_concurrent_jobs(self, count):
        self.max_concurrent_jobs = count

    def get_all_jobs(self):
        active_jobs = [worker.job for worker in self.active_workers]
        return active_jobs + self.job_queue + self.completed_jobs

    def clear_completed_jobs(self):
        self.completed_jobs.clear()
        self.job_list_changed.emit()

    def add_job_to_queue(self, job):
        self.job_queue.append(job)
        self._record_job(job)
        self.job_list_changed.emit()
        self._track_queue_size(job, job.get('report', {}).get('total_size', 0))
        if self.is_running:
            self._start_available_jobs()

    def remove_job_by_id(self, job_id_to_remove):
        if self.is_running:
            QMessageBox.warning(self.window, "Cannot Remove Job", "Jobs cannot be removed while the queue is running.")
            return
        initial_len = len(self.job_queue)
        removed = [job for job in self.job_queue if job['id'] == job_id_to_remove]
        self.job_queue = [job for job in self.job_queue if job['id'] != job_id_to_remove]
        if len(self.job_queue) < initial_len:
            for job in removed:
                # Its scan may still be filling the job's file list.
                for scan in self.scan_workers:
                    if scan.job is job:
                        scan.stop = True
            self._journal('delete_job', job_id_to_remove)
            self.job_list_changed.emit()
            self.queue_state_changed.emit(self.is_running, self.job_queue)
            return
        initial_len = len(self.completed_jobs)
        self.completed_jobs = [job for job in self.completed_jobs if job['id'] != job_id_to_remove]
        if len(self.completed_jobs) < initial_len:
            self._journal('delete_job', job_id_to_remove)
            self.job_list_changed.emit()
            return

    # --- Finishing what a crash interrupted ---------------------------------

    def count_interrupted(self):
        return self._journal('count_interrupted_jobs') or 0

    def requeue_interrupted(self):
        """Puts copy jobs that were cut off (Slate quit or crashed) back in the queue.
        Files that are already at the destination are checked, not copied again."""
        known = {j['id'] for j in self.get_all_jobs()}
        restored = 0
        for job in self._journal('get_interrupted_jobs') or []:
            if job.get('id') in known or job.get('job_type', 'copy') != 'copy':
                continue
            if not job.get('sources') or not job.get('destinations'):
                continue
            job['dest_roots'] = job.get('dest_roots') or _dest_roots_from_resolved(job)
            if any(len(job['dest_roots'].get(s) or ()) != len(job['destinations']) for s in job['sources']):
                # Without its folders the job could be copied somewhere new. Leave it to the user.
                log.warning("[%s] Not re-queued: its destination folders were not recorded", job.get('id'))
                self._journal('mark_jobs_status', 'Cancelled', job_uids=[job['id']])
                continue
            job['status'] = 'Queued'
            job['report'] = {'total_size': 0}
            job.setdefault('metadata', {})
            job.setdefault('checksum_method', 'xxHash (Fast)')
            log.info("[%s] Re-queued after an interrupted run", job['id'])
            self._scan_and_queue(job)
            known.add(job['id'])
            restored += 1
        return restored

    def discard_interrupted(self):
        self._journal('mark_jobs_status', 'Cancelled')

    def retry_failed_files(self, job):
        """Queues a new job that copies only the files of `job` that failed.
        Returns how many files it will try again."""
        if job.get("job_type", "copy") != "copy":
            return 0
        retry = [f['source'] for f in failed_files(job) if os.path.exists(f['source'])]
        if not retry:
            return 0
        sources = [s for s in job.get('sources', [])
                   if any(f == s or f.startswith(s.rstrip(os.sep) + os.sep) for f in retry)]
        dest_roots = job.get('dest_roots') or _dest_roots_from_report(job)
        new_job = {
            "id": self._new_job_id(),
            "sources": sources,
            "destinations": list(job['destinations']),
            "dest_roots": {s: dest_roots[s] for s in sources if s in dest_roots},
            "destination_roles": dict(job.get('destination_roles') or {}),
            "checksum_method": job.get('checksum_method', 'xxHash (Fast)'),
            "status": "Scanning",
            "eject_on_completion": False,
            "author": job.get('author'),
            "metadata": dict(job.get('metadata') or {}),
            "verification_mode": job.get('verification_mode', 'full'),
            "defer_post_process": True,
            "retry_of": job['id'],
            "report": {"total_size": 0},
        }
        if len(new_job['dest_roots']) != len(sources):
            # Without the original folders the files could land somewhere new.
            log.warning("[%s] Cannot retry: the destination folders of this job are not known", job['id'])
            return 0
        log.info("[%s] Retrying %s failed file(s) as %s", job['id'], len(retry), new_job['id'])
        self._scan_and_queue(new_job, only_files=retry)
        if not self.is_running:
            self.start_or_pause_queue()
        return len(retry)

    def start_or_pause_queue(self):
        if not self.is_running:
            if not self.job_queue:
                return
            self.current_queue_had_errors = False
            self.is_running = True
            self.is_paused = False
            copy_jobs = [j for j in self.job_queue if j.get("job_type", "copy") == "copy"]
            self.queue_job_sizes = {j['id']: j.get('report', {}).get('total_size', 0) for j in copy_jobs}
            self.total_queue_size = sum(self.queue_job_sizes.values())
            self.total_bytes_processed_in_queue = 0
            self.active_job_progress = {}
            # --- REFACTOR: Reset speed calculation history ---
            self.speed_history.clear()
            self.queue_start_time = time.monotonic()
            self.last_progress_update_time = self.queue_start_time
            self.speed_history.append((self.queue_start_time, 0))
            self.keep_awake.start()
            self.queue_state_changed.emit(self.is_running, self.job_queue)
            # Clear whatever the previous queue left on the bar.
            self.overall_progress_updated.emit(0, "Starting queue...", 0.0, -1)
            self._start_available_jobs()
        else:
            if self.is_paused:
                self.is_paused = False
                for worker in self.active_workers:
                    worker.resume()
                # Un-pause timers
                self.queue_start_time += (time.monotonic() - self.pause_time)
                self.last_progress_update_time += (time.monotonic() - self.pause_time)
                # The paused stretch must not count against the transfer speed.
                self.speed_history.clear()
                self.speed_history.append((time.monotonic(), self.total_bytes_processed_in_queue))
            else:
                self.is_paused = True
                self.pause_time = time.monotonic()
                for worker in self.active_workers:
                    worker.pause()
            self.queue_state_changed.emit(self.is_running, self.job_queue)

    def cancel_queue(self, confirm=True):
        if not self.is_running:
            return
        if confirm:
            reply = QMessageBox.question(self.window, "Cancel Queue", "Are you sure you want to cancel all running and queued jobs?", QMessageBox.Yes | QMessageBox.No, QMessageBox.No)
            if reply != QMessageBox.Yes:
                return
        log.info("Queue cancelled by user")
        for scan in self.scan_workers:
            scan.stop = True
        # Running jobs stop at the next chunk, clean up their half-written
        # files, and report back as 'Cancelled' through on_job_finished.
        for worker in self.active_workers[:]:
            worker.cancel()
        # Jobs that had not started yet are simply marked and set aside.
        for job in self.job_queue:
            job['status'] = 'Cancelled'
            self._record_status(job)
            self.completed_jobs.append(job)
        self.job_queue = []
        self.is_running = False
        self.is_paused = False
        self.keep_awake.stop()
        self.job_list_changed.emit()
        self.queue_state_changed.emit(self.is_running, self.job_queue)

    def shutdown(self, timeout_ms=15000):
        """Called when the app closes: stop everything and wait for it to finish,
        so no thread is still writing when the window goes away."""
        self.cancel_queue(confirm=False)
        self.post_process_queue.clear()
        post = getattr(self, 'post_process_worker', None)
        if post is not None:
            post.stop = True
        for scan in self.scan_workers:
            scan.stop = True
        for thread in [*self.active_workers, *self.scan_workers, post]:
            if thread is not None and thread.isRunning():
                if not thread.wait(timeout_ms):
                    log.warning("A background task was still running when Slate closed")
        self.keep_awake.stop()

    def _start_available_jobs(self):
        while len(self.active_workers) < self.max_concurrent_jobs and self.job_queue:
            job = self.job_queue.pop(0)
            if job['status'] == 'Cancelled':
                self.completed_jobs.append(job)
                continue

            # A job still being scanned starts too: the copy takes files as the scan finds them.
            job['status'] = 'Running'

            job_id = job['id']
            job_type = job.get("job_type", "copy")
            if job_type == "mhl_verify":
                worker = MHLVerifyWorker(job)
                worker.progress.connect(lambda p, t, s, e, jid=job_id: self.overall_progress_updated.emit(p, f"Verifying MHL: {t}", s, e))
            else:
                worker = TransferWorker(job, self.window.project_path)
                self.active_job_progress[job_id] = 0
                worker.progress.connect(self._on_worker_progress_updated)
            worker.file_progress.connect(
                lambda p, t, path, s, jid=job_id: self.job_file_progress_updated.emit(jid, p, t, path, s)
            )
            worker.job_finished.connect(self.on_job_finished)
            worker.error.connect(lambda msg, jid=job_id: self.job_file_progress_updated.emit(jid, 0, f"ERROR: {msg}", "", 0.0))
            worker.finished.connect(lambda w=worker: self._on_worker_finished(w))
            self.active_workers.append(worker)
            self.job_list_changed.emit()
            if job_type == "mhl_verify":
                log.info("[%s] MHL check started: %s against %s", job_id, job['mhl_file'], job['target_dir'])
            else:
                log.info("[%s] Copy started: %s -> %s (%s, check: %s)", job_id, job['sources'], job['destinations'],
                         job['checksum_method'], job.get('verification_mode', 'full'))
            worker.start()

    # --- START REFACTOR: Implement rolling average calculation ---
    def _on_worker_progress_updated(self, job_id, bytes_processed_in_job, speed_mbps, eta_seconds):
        if job_id not in self.active_job_progress:
            return

        # Calculate how many new bytes were processed since the last update
        delta = bytes_processed_in_job - self.active_job_progress[job_id]
        if delta <= 0:
            return # No change, no update needed

        self.total_bytes_processed_in_queue += delta
        self.active_job_progress[job_id] = bytes_processed_in_job

        # Update speed history for rolling average
        current_time = time.monotonic()
        self.speed_history.append((current_time, self.total_bytes_processed_in_queue))

        # Prune old history points (older than 10 seconds)
        while len(self.speed_history) > 2 and current_time - self.speed_history[0][0] > 10:
            self.speed_history.popleft()

        # Calculate rolling average speed
        overall_speed_mbps = 0.0
        if len(self.speed_history) > 1:
            time_delta = self.speed_history[-1][0] - self.speed_history[0][0]
            byte_delta = self.speed_history[-1][1] - self.speed_history[0][1]
            # Two updates a few microseconds apart would give a huge, meaningless speed.
            if time_delta > 0.001:
                speed_bps = byte_delta / time_delta
                overall_speed_mbps = speed_bps / (1024 * 1024)

        # Calculate ETA based on the rolling average speed
        bytes_remaining = max(0, self.total_queue_size - self.total_bytes_processed_in_queue)
        if overall_speed_mbps > 0:
            # Round up so a queue with work left never reads as 0 seconds ("Done").
            overall_eta_seconds = min(math.ceil(bytes_remaining / (overall_speed_mbps * 1024 * 1024)), MAX_ETA_SECONDS)
        else:
            overall_eta_seconds = -1

        # Calculate overall percentage
        percent = min(100, int((self.total_bytes_processed_in_queue / self.total_queue_size) * 100)) if self.total_queue_size > 0 else 0

        text = f"Processing queue... ({len(self.active_workers)} active jobs)"
        self.overall_progress_updated.emit(percent, text, overall_speed_mbps, overall_eta_seconds)
    # --- END REFACTOR ---

    def _on_worker_finished(self, worker):
        if worker in self.active_workers:
            self.active_workers.remove(worker)
        if self.is_running:
            self._start_available_jobs()
        if not self.job_queue and not self.active_workers:
            self.queue_finished()

    def on_job_finished(self, report_data):
        job_id = report_data['job_id']
        finished_worker_job = None
        for worker in self.active_workers:
            if worker.job['id'] == job_id:
                finished_worker_job = worker.job
                break
        if not finished_worker_job:
            return

        # --- START REFACTOR: Remove flawed "true-up" logic ---
        # The worker's progress signals are now the single source of truth.
        # This prevents over-counting and negative ETAs.
        self.active_job_progress.pop(job_id, 0)
        # --- END REFACTOR ---

        self.completed_jobs.append(finished_worker_job)
        finished_worker_job['status'] = report_data['status']
        finished_worker_job['report'] = report_data
        self._record_status(finished_worker_job, report=report_data)
        self._log_finished(report_data)

        status_lower = report_data.get('status', '').lower()
        if 'error' in status_lower or 'failed' in status_lower or 'issues' in status_lower:
            self.current_queue_had_errors = True
            self.play_sound.emit("error")
            if finished_worker_job.get("job_type", "copy") == "copy":
                self.copy_problems_found.emit(report_data)
        elif (report_data.get('status') == 'Completed' and finished_worker_job.get("job_type", "copy") == "copy"
              and not self.window.global_settings.get("defer_post_process", False)):
            self.post_process_queue.append(finished_worker_job)
            self._start_post_processing_if_needed()
        self.job_list_changed.emit()
        if finished_worker_job.get("job_type") == "mhl_verify" and report_data.get('status') == 'Completed with issues':
            self.mhl_verify_report_ready.emit(report_data)
        ejectable_sources = report_data.get('ejectable_sources_on_success', [])
        if ejectable_sources:
            self.ejection_requested.emit(ejectable_sources)
        self.job_record_changed.emit()

    def _log_finished(self, report):
        took = ""
        if report.get('start_time') and report.get('end_time'):
            took = f" in {str(report['end_time'] - report['start_time']).split('.')[0]}"
        if 'mhl_file' in report:
            log.info("[%s] MHL check finished: %s. %s verified, %s failed, %s missing%s", report['job_id'], report['status'],
                     report['verified_count'], report['failed_count'], report['missing_count'], took)
            return
        files = report.get('files', [])
        good = sum(1 for f in files if f.get('status') in GOOD_FILE_STATUSES)
        level = log.info if report['status'] in ('Completed', 'Cancelled') else log.error
        level("[%s] Copy finished: %s. %s of %s files good, %s bytes, %s problem(s)%s", report['job_id'], report['status'],
              good, len(files), report.get('total_size', 0), len(report.get('errors', [])), took)
        for m in report.get('manifests', []):
            if m.get('path'):
                log.info("[%s] Manifest written: %s (%s files)", report['job_id'], m['path'], m['files'])

    def queue_finished(self):
        was_running = self.is_running
        self.is_running = False
        self.is_paused = False
        self.keep_awake.stop()
        self.queue_state_changed.emit(self.is_running, self.job_queue)
        # Sent after the state change, so the result stays on screen instead of
        # being reset to "idle" straight away.
        if was_running:
            if not self.current_queue_had_errors:
                self.play_sound.emit("success")
                self.overall_progress_updated.emit(100, "Queue completed", 0.0, 0)
            else:
                self.overall_progress_updated.emit(100, "Queue completed with errors", 0.0, 0)

    def run_post_process_for_job(self, job_data):
        if job_data:
            self.post_process_queue.append(job_data)
            self._start_post_processing_if_needed()

    def _start_post_processing_if_needed(self):
        if hasattr(self, 'post_process_worker') and self.post_process_worker.isRunning():
            return
        if not self.post_process_queue:
            self.post_process_status_updated.emit("")
            return
        next_job = self.post_process_queue.pop(0)
        next_job['status'] = 'Post-processing'
        self.job_list_changed.emit()
        self.post_process_worker = PostProcessWorker(next_job, self.window.project_path)
        self.post_process_worker.progress.connect(lambda cur, tot, name: self.post_process_status_updated.emit(f"Post-processing: {name} ({cur}/{tot})"))
        self.post_process_worker.file_processed.connect(self._on_file_processed)
        self.post_process_worker.job_processed.connect(self._on_job_processed)
        self.post_process_worker.start()

    def _on_file_processed(self, job_id, source_path, updates):
        for job in self.completed_jobs:
            if job['id'] == job_id:
                if 'files' in job['report']:
                    for file_info in job['report']['files']:
                        if file_info['source'] == source_path:
                            file_info.update(updates)
                            break
                break

    def _on_job_processed(self, job_id):
        for job in self.completed_jobs:
            if job['id'] == job_id:
                job['status'] = 'Processed'
                break
        self.job_list_changed.emit()
        self.job_record_changed.emit()
        self._start_post_processing_if_needed()
