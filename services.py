# services.py
import psutil
from PySide6.QtCore import QObject, QTimer, Signal

from workers import EjectWorker


class DriveMonitorService(QObject):
    drives_added = Signal(set)
    drives_removed = Signal(set)
    error = Signal(str)

    def __init__(self, parent=None):
        super().__init__(parent)
        self.current_mounts = set()
        self._timer = QTimer(self)
        self._timer.setInterval(3000)
        self._timer.timeout.connect(self.refresh)

    def start(self, initial_mounts=None, interval_ms=3000):
        if initial_mounts is None:
            try:
                initial_mounts = {p.mountpoint for p in psutil.disk_partitions()}
            except Exception as e:
                self.error.emit(f"Error getting disk partitions: {e}")
                return
        self.current_mounts = set(initial_mounts)
        self._timer.setInterval(interval_ms)
        self._timer.start()

    def stop(self):
        self._timer.stop()

    def refresh(self):
        try:
            current_drives = set(p.mountpoint for p in psutil.disk_partitions())
        except Exception as e:
            self.error.emit(f"Error getting disk partitions: {e}")
            return
        new_drives = current_drives - self.current_mounts
        removed_drives = self.current_mounts - current_drives
        if new_drives:
            self.drives_added.emit(new_drives)
        if removed_drives:
            self.drives_removed.emit(removed_drives)
        self.current_mounts = current_drives


class EjectService(QObject):
    ejection_finished = Signal(str, bool)

    def __init__(self, parent=None):
        super().__init__(parent)
        self._pending_ejects = []
        self.eject_worker = None

    @property
    def busy(self):
        return bool(self.eject_worker and self.eject_worker.isRunning())

    def request_eject(self, path):
        self._pending_ejects.append(path)
        self._start_next()

    def _start_next(self):
        if self.eject_worker and self.eject_worker.isRunning():
            return
        if not self._pending_ejects:
            return
        path = self._pending_ejects.pop(0)
        self.eject_worker = EjectWorker(path)
        self.eject_worker.ejection_finished.connect(self._on_worker_finished)
        self.eject_worker.start()

    def _on_worker_finished(self, path, success):
        self.ejection_finished.emit(path, success)
        self.eject_worker = None
        self._start_next()
