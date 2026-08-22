# app_models.py
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class JobStatus(Enum):
    QUEUED = "Queued"
    RUNNING = "Running"
    CANCELLED = "Cancelled"
    COMPLETED = "Completed"
    COMPLETED_WITH_ERRORS = "Completed with errors"
    POST_PROCESSING = "Post-processing"
    PROCESSED = "Processed"
    COMPLETED_WITH_ISSUES = "Completed with issues"
    FAILED = "Failed"

    @classmethod
    def from_label(cls, label):
        try:
            return cls(label)
        except ValueError:
            return cls.QUEUED


@dataclass
class Job:
    id: str = ""
    status: JobStatus = JobStatus.QUEUED
    job_type: str = "copy"
    mhl_file: Optional[str] = None
    target_dir: Optional[str] = None
    sources: list = field(default_factory=list)
    destinations: list = field(default_factory=list)
    resolved_dests: dict = field(default_factory=dict)
    checksum_method: str = "xxHash (Fast)"
    verification_mode: str = "full"
    eject_on_completion: bool = False
    skip_existing: bool = True
    resume_partial: bool = True
    destination_roles: dict = field(default_factory=dict)
    defer_post_process: bool = False
    metadata: dict = field(default_factory=dict)
    report: dict = field(default_factory=dict)

    @property
    def status_label(self):
        return self.status.value

    def to_dict(self):
        state = {
            "id": self.id, "status": self.status_label, "job_type": self.job_type,
            "mhl_file": self.mhl_file, "target_dir": self.target_dir,
            "sources": self.sources, "destinations": self.destinations,
            "resolved_dests": self.resolved_dests,
            "checksum_method": self.checksum_method,
            "verification_mode": self.verification_mode,
            "eject_on_completion": self.eject_on_completion,
            "skip_existing": self.skip_existing, "resume_partial": self.resume_partial,
            "destination_roles": self.destination_roles,
            "defer_post_process": self.defer_post_process,
            "metadata": self.metadata, "report": self.report,
        }
        return state

    @classmethod
    def from_dict(cls, state):
        data = dict(state)
        data["status"] = JobStatus.from_label(data.get("status", "Queued"))
        valid = {f.name for f in cls.__dataclass_fields__.values()}
        return cls(**{k: v for k, v in data.items() if k in valid})

    @classmethod
    def coerce(cls, obj):
        if isinstance(obj, cls):
            return obj
        return cls.from_dict(obj or {})

    def __getitem__(self, key):
        return self.to_dict()[key]

    def get(self, key, default=None):
        return self.to_dict().get(key, default)

    def __contains__(self, key):
        return key in self.to_dict()
