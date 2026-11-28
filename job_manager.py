# job_manager.py
import math
import time
import queue
from datetime import datetime
from collections import deque
from PySide6.QtCore import QObject, Signal
from PySide6.QtWidgets import QMessageBox

from app_log import log
from copy_engine import find_path_conflict
from keep_awake import KeepAwake
from workers import TransferWorker, PostProcessWorker, MHLVerifyWorker, ScanWorker

# Signal ETA arguments are C ints; a stalled drive must not overflow them.
MAX_ETA_SECONDS = 2**31 - 1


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
        self.scan_worker = None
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

    def create_job_from_ui(self):
        # Allow starting a new job even if another is scanning, but for simplicity
        # we still restrict one scan at a time if the UI depends on it (which it does slightly).
        if self.scan_worker and self.scan_worker.isRunning():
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

        file_queue = queue.Queue()
        job_id = f"Job_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{len(self.get_all_jobs()) + 1}"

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

        # Create the Job object immediately
        job = {
            "id": job_id,
            "sources": sources,
            "destinations": destinations,
            "checksum_method": job_params['checksum_method'],
            "status": "Scanning",
            "eject_on_completion": job_params['eject_on_completion'],
            "author": self.window.global_settings.get("dit_name") or None,
            "metadata": job_params['metadata'],
            "verification_mode": job_params['verification_mode'],
            "defer_post_process": job_params['defer_post_process'],
            "report": {"total_size": 0}, # Initial size is 0
            "file_queue": file_queue, # Runtime object
        }

        self.scan_worker = ScanWorker(job_params, file_queue)
        self.scan_worker.job = job
        self.scan_worker.scan_progress.connect(lambda f, s: self.on_scan_progress(job, f, s))
        self.scan_worker.scan_finished.connect(lambda params: self.on_scan_finished_update_job(job, params))

        # We don't block controls anymore, or maybe we do just for simplicity of "adding" jobs?
        # The user requested scalability. Non-blocking UI is key.
        # But we must ensure the user doesn't change naming presets while scan is running for THIS job.
        # For now, let's keep controls disabled during the "add" phase, but we want the transfer to start ASAP.
        # Actually, "Add to Queue" usually just adds it. If we auto-start, we need `start_or_pause_queue` logic.
        
        self.add_job_to_queue(job)
        self.window.card_counter += 1
        self.scan_worker.start()

        # Explicitly start the queue if it's not already running.
        # This ensures the TransferWorker picks up the new job (which is in "Scanning" state) immediately.
        # We might need to adjust `_start_available_jobs` to pick up "Scanning" jobs too.
        if not self.is_running:
             self.start_or_pause_queue()

    def _track_queue_size(self, job, size):
        # The bar's 100% is the size of every copy job in this run of the queue.
        # Jobs are scanned while they copy, so their sizes grow as the scan goes.
        if self.is_running and job.get("job_type", "copy") == "copy":
            self.queue_job_sizes[job['id']] = size
            self.total_queue_size = sum(self.queue_job_sizes.values())

    def on_scan_progress(self, job, files_found, current_total_size):
        if 'report' in job:
            job['report']['total_size'] = current_total_size
        self._track_queue_size(job, current_total_size)

    def on_scan_finished_update_job(self, job, job_params):
        # Update the job record with final scan details (for report/restart)
        if job['status'] in ("Scanning", "Queued", "Running"):
            job['report']['total_size'] = job_params['total_size']
            self._track_queue_size(job, job_params['total_size'])

        # If the job hasn't started yet (unlikely if queue is running), update status
        if job['status'] == "Scanning":
            job['status'] = "Queued"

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
        self.job_list_changed.emit()
        self._track_queue_size(job, job.get('report', {}).get('total_size', 0))
        if self.is_running:
            self._start_available_jobs()

    def remove_job_by_id(self, job_id_to_remove):
        if self.is_running:
            QMessageBox.warning(self.window, "Cannot Remove Job", "Jobs cannot be removed while the queue is running.")
            return
        initial_len = len(self.job_queue)
        self.job_queue = [job for job in self.job_queue if job['id'] != job_id_to_remove]
        if len(self.job_queue) < initial_len:
            self.job_list_changed.emit()
            self.queue_state_changed.emit(self.is_running, self.job_queue)
            return
        initial_len = len(self.completed_jobs)
        self.completed_jobs = [job for job in self.completed_jobs if job['id'] != job_id_to_remove]
        if len(self.completed_jobs) < initial_len:
            self.job_list_changed.emit()
            return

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
        if self.scan_worker and self.scan_worker.isRunning():
            self.scan_worker.stop = True
        # Running jobs stop at the next chunk, clean up their half-written
        # files, and report back as 'Cancelled' through on_job_finished.
        for worker in self.active_workers[:]:
            worker.cancel()
        # Jobs that had not started yet are simply marked and set aside.
        for job in self.job_queue:
            job['status'] = 'Cancelled'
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
        for thread in [*self.active_workers, self.scan_worker, post]:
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

            # Allow "Scanning" jobs to start running (TransferWorker will consume from queue)
            # If it's "Queued" or "Scanning", it's valid to start.
            if job['status'] == "Scanning":
                 # Keep it as "Scanning" or change to "Running"?
                 # If we change to "Running", the UI icon updates.
                 # The ScanWorker is still running in background.
                 job['status'] = 'Running'
            else:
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
            if time_delta > 0:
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
        good = sum(1 for f in files if f.get('status') in ('Verified', 'Copied (Unverified)'))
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