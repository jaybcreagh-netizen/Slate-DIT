import os
import shutil
import tempfile
import unittest
from datetime import datetime

import db


class TestJobJournal(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.saved_path = db.DB_PATH
        db.DB_PATH = os.path.join(self.tmp, "slate.db")
        self.project = os.path.join(self.tmp, "Project")

    def tearDown(self):
        db.close()
        db.DB_PATH = self.saved_path
        shutil.rmtree(self.tmp, ignore_errors=True)

    def job(self, uid, status="Queued"):
        return {"id": uid, "status": status, "sources": ["/card"], "destinations": ["/drive"],
                "dest_roots": {"/card": ["/drive/A001"]}, "report": {"total_size": 10}}

    def test_unfinished_jobs_come_back(self):
        for uid, status in (("a", "Scanning"), ("b", "Queued"), ("c", "Running"), ("d", "Completed")):
            db.upsert_job(self.job(uid, status), self.project)
        self.assertEqual(db.count_interrupted_jobs(self.project), 3)
        back = {j["id"]: j for j in db.get_interrupted_jobs(self.project)}
        self.assertEqual(set(back), {"a", "b", "c"})
        self.assertEqual(back["c"]["dest_roots"], {"/card": ["/drive/A001"]})

    def test_finishing_a_job_takes_it_off_the_list(self):
        db.upsert_job(self.job("a"), self.project)
        report = {"total_size": 10, "start_time": datetime(2026, 11, 28, 9, 0), "files": []}
        db.update_job_status("a", "Completed", self.project, report=report)
        self.assertEqual(db.count_interrupted_jobs(self.project), 0)

    def test_projects_are_kept_apart(self):
        db.upsert_job(self.job("a"), self.project)
        db.upsert_job(self.job("a"), self.project + "2")
        db.mark_jobs_status("Cancelled", self.project)
        self.assertEqual(db.count_interrupted_jobs(self.project), 0)
        self.assertEqual(db.count_interrupted_jobs(self.project + "2"), 1)

    def test_delete(self):
        db.upsert_job(self.job("a"), self.project)
        db.delete_job("a", self.project)
        self.assertEqual(db.count_interrupted_jobs(self.project), 0)

    def test_report_times_survive_the_round_trip(self):
        when = datetime(2026, 11, 28, 9, 30)
        db.upsert_job(dict(self.job("a"), report={"total_size": 1, "start_time": when}), self.project)
        self.assertEqual(db.get_interrupted_jobs(self.project)[0]["report"]["start_time"], when)


if __name__ == "__main__":
    unittest.main()
