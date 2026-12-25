import contextlib
import io
import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from flow.__main__ import main
from flow.schedule import Scheduler, timestamp, iso
from flow.source import DataError
from flow.store import Store


class ScheduleTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.now = 1_800_000_000
        self.store = Store(self.root/"workspace")
        self.scheduler = Scheduler(self.store, clock=lambda: self.now)
        self.src = self.root/"data.csv"
        self.src.write_text("id\n1\n2\n",encoding="utf-8")
        self.pipe = self.root/"contract.json"
        self.pipe.write_text(json.dumps({"name":"demo","source":{"kind":"csv"},
            "rules":[{"id":"id-required","kind":"required","columns":["id"]}],
            "gate":{"max_rejected_fraction":"0","min_clean_rows":1}}),encoding="utf-8")

    def register(self,name="daily",due=None,attempts=3):
        return self.scheduler.add(name,self.pipe,self.src,1,self.now if due is None else due,attempts,1)

    def test_first_due_and_replay(self):
        self.register(due=self.now+60)
        self.assertEqual(self.scheduler.run_due(),[])
        self.now += 60
        result = self.scheduler.run_due()[0]
        self.assertEqual(result["status"],"passed")
        self.assertTrue(self.store.verify(result["run_id"])["verified"])
        self.assertEqual(self.scheduler.run_due(),[])
        self.assertEqual(len(self.store.history()),1)

    def test_coalesce_missed_slots(self):
        self.register(due=self.now-190)
        self.assertEqual(self.scheduler.run_due()[0]["coalesced"],3)
        self.assertEqual(self.scheduler.list()[0]["next_due"],iso(self.now+50))
        self.assertEqual(self.scheduler.run_due(),[])

    def test_claim_concurrency_and_stale_worker(self):
        self.register()
        def claim(_):
            return Scheduler(self.store,clock=lambda:self.now).claim()
        with ThreadPoolExecutor(max_workers=8) as pool:
            jobs = [x for x in pool.map(claim,range(8)) if x is not None]
        self.assertEqual(len(jobs),1)
        self.scheduler.abandon("daily",jobs[0]["due"],"confirmed stopped")
        with self.assertRaisesRegex(DataError,"no longer claimed"):
            self.scheduler.execute(jobs[0])
        self.assertEqual(self.store.history(),[])
        self.assertEqual(list(self.store.runs.iterdir()),[])
        self.assertEqual(self.scheduler.history("daily")[0]["status"],"abandoned")

    def test_input_error_retries_then_succeeds(self):
        self.register()
        self.src.unlink()
        self.assertEqual(self.scheduler.run_due()[0]["status"],"retry_wait")
        self.assertEqual(self.scheduler.run_due(),[])
        self.src.write_text("id\n2\n")
        self.now += 60
        outcome = self.scheduler.run_due()[0]
        self.assertEqual((outcome["status"],outcome["attempt"]),("passed",2))
        # An overdue next occurrence can also run after the retry resolves.
        history = self.scheduler.history("daily")
        self.assertIn("retry_wait",[x["attempt_status"] for x in history])

    def test_exhausted_retries(self):
        self.register(attempts=2)
        self.src.unlink()
        first = self.scheduler.run_due()[0]
        self.assertEqual(first["status"],"retry_wait")
        self.now += 60
        second = self.scheduler.run_due(limit=1)[0]
        self.assertEqual((second["status"],second["attempt"]),("failed",2))
        self.assertEqual(self.store.history(),[])

    def test_failed_gate_preserves_artifacts_without_retry(self):
        self.register()
        self.src.write_text('id\n""\n')
        outcome = self.scheduler.run_due()[0]
        self.assertEqual(outcome["status"],"gate_failed")
        self.assertTrue(self.store.verify(outcome["run_id"])["verified"])
        self.assertEqual(self.scheduler.run_due(),[])
        self.assertEqual(self.scheduler.history("daily")[0]["attempt"],1)

    def test_drift_uses_preceding_passing_baseline(self):
        self.register()
        baseline = self.scheduler.run_due()[0]
        self.now += 60
        self.src.write_text('id\n1\n""\n')
        rejected = self.scheduler.run_due()[0]
        drift = self.scheduler.drift("daily",timestamp(rejected["due"]))
        self.assertEqual((drift["before"],drift["after"]),(baseline["run_id"],rejected["run_id"]))
        self.assertEqual(drift["delta"]["rejected_rows"],1)
        self.now += 60
        self.src.write_text("id\n3\n4\n5\n")
        passed = self.scheduler.run_due()[0]
        self.assertEqual(self.scheduler.drift("daily",timestamp(passed["due"]))["before"],baseline["run_id"])

    def test_pause_resume_keeps_claim_state(self):
        self.register()
        self.scheduler.set_enabled("daily",False)
        self.now += 120
        self.assertEqual(self.scheduler.run_due(),[])
        self.scheduler.set_enabled("daily",True)
        self.assertEqual(self.scheduler.run_due()[0]["coalesced"],2)

    def test_storage_failure_requires_operator_recovery(self):
        self.register()
        with patch.object(self.store,"save",side_effect=OSError("disk error")):
            with self.assertRaises(OSError):
                self.scheduler.run_due()
        self.now += 120
        self.assertEqual(self.scheduler.run_due(),[])
        self.assertEqual(self.scheduler.list()[0]["active_status"],"running")
        self.scheduler.abandon("daily",self.now-120,"worker stopped")
        self.assertEqual(self.scheduler.run_due()[0]["status"],"passed")

    def test_finalization_failure_rolls_back_artifacts_and_catalog(self):
        self.register()
        with patch.object(self.scheduler,"_finish",side_effect=DataError("audit unavailable")):
            with self.assertRaises(DataError):
                self.scheduler.run_due()
        self.assertEqual(self.store.history(),[])
        self.assertEqual(list(self.store.runs.iterdir()),[])
        self.assertEqual(self.scheduler.history("daily")[0]["status"],"running")

    def test_schedule_persists_across_process_objects(self):
        self.register()
        other = Scheduler(Store(self.root/"workspace"),clock=lambda:self.now)
        self.assertEqual(other.list()[0]["name"],"daily")
        self.assertEqual(other.run_due()[0]["status"],"passed")
        self.assertEqual(self.scheduler.run_due(),[])

    def test_name_and_interval_and_timestamp_validation(self):
        with self.assertRaises(DataError): self.register("../bad")
        with self.assertRaises(DataError): self.scheduler.add("daily",self.pipe,self.src,0,self.now)
        with self.assertRaises(DataError): timestamp("2026-12-24T10:00:00")
        self.assertEqual(timestamp("2026-12-24T10:00:00-06:00"),timestamp("2026-12-24T16:00:00Z"))
        self.register()
        with self.assertRaises(DataError): self.register()

    def test_cli_roundtrip(self):
        prefix=["--workspace",str(self.root/"cli")]
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(main(prefix+["schedule-add","demo","--pipeline",str(self.pipe),"--source",str(self.src),"--every-minutes","1440","--first-due","2000-01-01T00:00:00Z"]),0)
            self.assertEqual(main(prefix+["run-due"]),0)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(main(prefix+["schedule-history","demo"]),0)
        self.assertEqual(json.loads(out.getvalue())[0]["status"],"passed")


if __name__ == "__main__":
    unittest.main()
