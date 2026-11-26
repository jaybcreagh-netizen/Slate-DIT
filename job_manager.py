# job_manager.py
import math
import time
import os
from datetime import datetime
from collections import deque
from PySide6.QtCore import QObject, Signal
from PySide6.QtWidgets import QMessageBox

from workers import TransferWorker, PostProcessWorker, MHLVerifyWorker, ScanWorker
from utils import find_source_dest_conflicts
from app_models import Job, JobStatus
import db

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
        
        self.total_queue_size = 0
        self.total_bytes_processed_in_queue = 0
        self.queue_start_time = 0
        self.active_job_progress = {}

        # --- NEW: Attributes for rolling average speed calculation ---
        self.speed_history = deque() # (time, bytes) points from the last 10 seconds
        self.last_progress_update_time = 0

    def _normalize_queues(self):
        self.job_queue = [Job.coerce(j) for j in self.job_queue]
        self.completed_jobs = [Job.coerce(j) for j in self.completed_jobs]
        self.post_process_queue = [Job.coerce(j) for j in self.post_process_queue]

    def _project_path(self):
        return getattr(self.window, 'project_path', None)

    def create_job_from_ui(self):
        if self.scan_worker and self.scan_worker.isRunning():
            return
        
        sources = self.window.source_frame.path_list.get_all_paths()
        destinations = self.window.dest_frame.path_list.get_all_paths()

        if not sources or not destinations:
            QMessageBox.warning(self.window, "Missing Paths", "Please add at least one source and one destination.")
            return

        conflicts = find_source_dest_conflicts(sources, destinations)
        if conflicts:
            conflict_text = "\n".join(f"• {s}  ⇄  {d}" for s, d in conflicts)
            QMessageBox.warning(self.window, "Overlapping Paths", "The following sources and destinations overlap. Copying onto a source would destroy the original media:\n\n" + conflict_text)
            return

        job_params = {
            "sources": sources,
            "destinations": destinations,
            "naming_preset": self.window.naming_preset,
            "card_counter": self.window.card_counter,
            "has_template": bool(self.window.naming_preset.get("template")),
            "create_source_folder": self.window.create_source_folder_checkbox.isChecked(),
            "checksum_method": self.window.checksum_combo.currentText(),
            "eject_on_completion": self.window.eject_checkbox.isChecked(),
            "skip_existing": self.window.skip_existing_checkbox.isChecked(),
            "resume_partial": self.window.resume_checkbox.isChecked(),
            "destination_roles": self.window.dest_frame.path_list.get_roles(),
            "metadata": self.window.source_metadata,
            "verification_mode": self.window.global_settings.get("verification_mode", "full"),
            "defer_post_process": self.window.global_settings.get("defer_post_process", True)
        }

        self.scan_worker = ScanWorker(job_params)
        self.scan_worker.scan_finished.connect(self.on_scan_finished)
        self.scan_worker.scan_progress.connect(self._relay_scan_progress)
        self.scan_worker.finished.connect(self._on_scan_thread_finished)
        self.window._set_controls_enabled(False)
        self.scan_worker.start()

    def _relay_scan_progress(self, file_count, total_size, source_name):
        self.window.on_scan_progress(file_count, total_size, source_name)

    def _on_scan_thread_finished(self):
        self.window._set_controls_enabled(True)
        self.window.clear_scan_status()

    def on_scan_finished(self, job_params):
        job_id = f"Job_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{len(self.get_all_jobs()) + 1}"
        
        destinations = set()
        for paths in job_params['resolved_dests'].values():
            if paths:
                common_base = os.path.dirname(os.path.commonpath(paths))
                destinations.add(common_base)

        job = Job(
            id=job_id,
            status=JobStatus.QUEUED,
            sources=job_params['sources'],
            destinations=list(destinations),
            resolved_dests=job_params['resolved_dests'],
            checksum_method=job_params['checksum_method'],
            eject_on_completion=job_params['eject_on_completion'],
            skip_existing=job_params['skip_existing'],
            resume_partial=job_params['resume_partial'],
            destination_roles=job_params['destination_roles'],
            metadata=job_params['metadata'],
            verification_mode=job_params['verification_mode'],
            defer_post_process=job_params['defer_post_process'],
            report={"total_size": job_params['total_size']}
        )

        self.add_job_to_queue(job)
        self.window.card_counter += 1

    def set_max_concurrent_jobs(self, count):
        self.max_concurrent_jobs = count

    def get_all_jobs(self):
        self._normalize_queues()
        active_jobs = [worker.job.to_dict() for worker in self.active_workers]
        return active_jobs + [j.to_dict() for j in self.job_queue] + [j.to_dict() for j in self.completed_jobs]

    def clear_completed_jobs(self):
        self.completed_jobs.clear()
        self.job_list_changed.emit()

    def add_job_to_queue(self, job):
        self._normalize_queues()
        coerced = Job.coerce(job)
        self.job_queue.append(coerced)
        proj = self._project_path()
        if proj:
            try:
                db.upsert_job(coerced.to_dict(), proj)
            except Exception:
                pass
        self.job_list_changed.emit()
        if self.is_running:
            self._start_available_jobs()

    def remove_job_by_id(self, job_id_to_remove):
        if self.is_running:
            QMessageBox.warning(self.window, "Cannot Remove Job", "Jobs cannot be removed while the queue is running.")
            return
        self._normalize_queues()
        proj = self._project_path()
        initial_len = len(self.job_queue)
        self.job_queue = [job for job in self.job_queue if job.id != job_id_to_remove]
        if len(self.job_queue) < initial_len:
            if proj:
                try:
                    db.delete_job(job_id_to_remove, proj)
                except Exception:
                    pass
            self.job_list_changed.emit()
            self.queue_state_changed.emit(self.is_running, self.job_queue)
            return
        initial_len = len(self.completed_jobs)
        self.completed_jobs = [job for job in self.completed_jobs if job.id != job_id_to_remove]
        if len(self.completed_jobs) < initial_len:
            if proj:
                try:
                    db.delete_job(job_id_to_remove, proj)
                except Exception:
                    pass
            self.job_list_changed.emit()
            return

    def count_interrupted(self):
        proj = self._project_path()
        try:
            return db.count_interrupted_jobs(proj) if proj else 0
        except Exception:
            return 0

    def requeue_interrupted(self):
        self._normalize_queues()
        proj = self._project_path()
        if not proj:
            return 0
        restored = []
        existing_ids = {j.id for j in self.job_queue}
        for data in db.get_interrupted_jobs(proj):
            job = Job.coerce(data)
            job.status = JobStatus.QUEUED
            if job.id in existing_ids or any(w.job.id == job.id for w in self.active_workers):
                continue
            restored.append(job)
            existing_ids.add(job.id)
        if restored:
            self.job_queue.extend(restored)
            self.job_list_changed.emit()
            if self.is_running:
                self._start_available_jobs()
        return len(restored)

    def discard_interrupted(self):
        proj = self._project_path()
        if proj:
            try:
                db.mark_jobs_status('Cancelled', proj)
            except Exception:
                pass

    def retry_failed_files(self, job_dict):
        if isinstance(job_dict, dict):
            report = job_dict.get('report') or {}
            resolved_orig = job_dict.get('resolved_dests') or {}
            sources = job_dict.get('sources') or []
            destinations = job_dict.get('destinations') or []
            destination_roles = job_dict.get('destination_roles') or {}
            checksum_method = job_dict.get('checksum_method') or 'xxHash (Fast)'
            verification_mode = job_dict.get('verification_mode', 'full')
            metadata = job_dict.get('metadata') or {}
        else:
            return 0

        def _is_failed(file_info):
            status = file_info.get('status', '')
            return status.startswith('Error') or 'FAILED' in status or 'conflicting' in status or status == 'Size Mismatch or Missing'

        failed_sources = []
        total_size = 0
        seen = set()
        for f in report.get('files', []):
            src = f.get('source')
            if not src or src in seen or not _is_failed(f):
                continue
            if src not in resolved_orig:
                continue
            if not os.path.exists(src):
                continue
            seen.add(src)
            failed_sources.append(src)
            size = f.get('size')
            if not size:
                try:
                    size = os.path.getsize(src)
                except OSError:
                    size = 0
            total_size += size or 0

        if not failed_sources:
            return 0

        resolved = {s: list(resolved_orig[s]) for s in failed_sources}
        new_job = Job(
            id=f"Job_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{len(self.get_all_jobs()) + 1}",
            sources=list(sources),
            destinations=list(destinations),
            resolved_dests=resolved,
            destination_roles=dict(destination_roles),
            checksum_method=checksum_method,
            verification_mode=verification_mode,
            skip_existing=True,
            resume_partial=True,
            eject_on_completion=False,
            defer_post_process=True,
            metadata=dict(metadata),
            report={'total_size': total_size},
        )
        self.add_job_to_queue(new_job)
        self.job_list_changed.emit()
        return len(failed_sources)

    def start_or_pause_queue(self):
        if not self.is_running:
            if not self.job_queue:
                return
            self._normalize_queues()
            self.current_queue_had_errors = False
            self.is_running = True
            self.is_paused = False
            copy_jobs = [j for j in self.job_queue if (j.job_type or "copy") == "copy"]
            self.total_queue_size = sum(j.report.get('total_size', 0) for j in copy_jobs)
            self.total_bytes_processed_in_queue = 0
            self.active_job_progress = {}
            # --- REFACTOR: Reset speed calculation history ---
            self.speed_history.clear()
            self.queue_start_time = time.monotonic()
            self.last_progress_update_time = self.queue_start_time
            self.speed_history.append((self.queue_start_time, 0))
            self.queue_state_changed.emit(self.is_running, self.job_queue)
            # Clear whatever the previous queue left on the bar (e.g. "Queue completed").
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

    def cancel_queue(self, force=False):
        if not self.is_running:
            return
        if force or QMessageBox.question(self.window, "Cancel Queue", "Are you sure you want to cancel all running and queued jobs?", QMessageBox.Yes | QMessageBox.No, QMessageBox.No) == QMessageBox.Yes:
            self._normalize_queues()
            marked_uids = []
            for worker in self.active_workers[:]:
                worker.cancel()
                worker.job.status = JobStatus.CANCELLED
                marked_uids.append(worker.job.id)
            for job in self.job_queue:
                if job.status != JobStatus.CANCELLED:
                    job.status = JobStatus.CANCELLED
                    marked_uids.append(job.id)
            proj = self._project_path()
            if proj:
                try:
                    for uid in marked_uids:
                        db.update_job_status(uid, proj, 'Cancelled')
                except Exception:
                    pass
            self.is_running = False
            self.is_paused = False
            self.job_list_changed.emit()
            self.queue_state_changed.emit(self.is_running, self.job_queue)

    def _start_available_jobs(self):
        self._normalize_queues()
        while len(self.active_workers) < self.max_concurrent_jobs and self.job_queue:
            job = self.job_queue.pop(0)
            if job.status == JobStatus.CANCELLED:
                if not any(existing is job for existing in self.completed_jobs):
                    self.completed_jobs.append(job)
                continue
            job.status = JobStatus.RUNNING
            job_id = job.id
            job_type = job.job_type or "copy"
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
        self._normalize_queues()
        job_id = report_data['job_id']
        finished_worker_job = None
        for worker in self.active_workers:
            if worker.job.id == job_id:
                finished_worker_job = worker.job
                break
        if not finished_worker_job:
            return

        self.active_job_progress.pop(job_id, 0)

        self.completed_jobs.append(finished_worker_job)
        finished_worker_job.status = JobStatus.from_label(report_data['status'])
        finished_worker_job.report = report_data

        proj = self._project_path()
        if proj:
            try:
                db.update_job_status(finished_worker_job.id, proj, report_data['status'], report=report_data)
            except Exception:
                pass

        status_lower = report_data.get('status', '').lower()
        if 'error' in status_lower or 'failed' in status_lower:
            self.current_queue_had_errors = True
            self.play_sound.emit("error")
        elif not (finished_worker_job.defer_post_process or self.window.global_settings.get("defer_post_process", True)) and (finished_worker_job.job_type or "copy") == "copy":
            self.post_process_queue.append(finished_worker_job)
            self._start_post_processing_if_needed()
        self.job_list_changed.emit()
        if (finished_worker_job.job_type or "copy") == "mhl_verify" and report_data.get('status') == 'Completed with issues':
            self.mhl_verify_report_ready.emit(report_data)
        ejectable_sources = report_data.get('ejectable_sources_on_success', [])
        if ejectable_sources:
            self.ejection_requested.emit(ejectable_sources)

    def queue_finished(self):
        was_running = self.is_running
        self.is_running = False
        self.is_paused = False
        # The state change resets the UI to idle, so the completion update has to
        # come after it or the finished bar is wiped back to 0% immediately.
        self.queue_state_changed.emit(self.is_running, self.job_queue)
        if was_running:
            if not self.current_queue_had_errors:
                self.play_sound.emit("success")
                self.overall_progress_updated.emit(100, "Queue completed", 0.0, 0)
            else:
                self.overall_progress_updated.emit(100, "Queue completed with errors", 0.0, 0)
        
    def run_post_process_for_job(self, job_data):
        if job_data:
            self._normalize_queues()
            target_id = job_data.get('id') if isinstance(job_data, dict) else getattr(job_data, 'id', None)
            internal = next((j for j in self.completed_jobs if j.id == target_id), None)
            self.post_process_queue.append(internal or Job.coerce(job_data))
            self._start_post_processing_if_needed()

    def _start_post_processing_if_needed(self):
        if hasattr(self, 'post_process_worker') and self.post_process_worker.isRunning():
            return
        if not self.post_process_queue:
            self.post_process_status_updated.emit("")
            return
        next_job = Job.coerce(self.post_process_queue.pop(0))
        next_job.status = JobStatus.POST_PROCESSING
        self.job_list_changed.emit()
        self.post_process_worker = PostProcessWorker(next_job, self.window.project_path)
        self.post_process_worker.progress.connect(lambda cur, tot, name: self.post_process_status_updated.emit(f"Post-processing: {name} ({cur}/{tot})"))
        self.post_process_worker.file_processed.connect(self._on_file_processed)
        self.post_process_worker.job_processed.connect(self._on_job_processed)
        self.post_process_worker.start()

    def _on_file_processed(self, job_id, source_path, updates):
        for job in self.completed_jobs:
            if job.id == job_id:
                if 'files' in job.report:
                    for file_info in job.report['files']:
                        if file_info['source'] == source_path:
                            file_info.update(updates)
                            break
                break

    def _on_job_processed(self, job_id):
        for job in self.completed_jobs:
            if job.id == job_id:
                job.status = JobStatus.PROCESSED
                break
        self.job_list_changed.emit()
        self._start_post_processing_if_needed()