import json
import shutil
import tempfile
import unittest
from pathlib import Path

from fastapi.testclient import TestClient
from flow.web import create_app, EXAMPLES
from flow.store import Store
from flow.schedule import Scheduler, timestamp

HEADER={"X-DataFlow-Local":"1"}

class WorkbenchTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root=Path(self.temp.name)
        self.workspace=root/"workspace"
        self.input=root/"inputs"
        self.input.mkdir()
        shutil.copy(EXAMPLES/"sales_dirty.csv",self.input)
        self.definition=(EXAMPLES/"sales_pipeline.json").read_text()
        self.client=TestClient(create_app(self.workspace,self.input,testing=True))
        self.addCleanup(self.client.close)

    def run_sample(self,definition=None,source="sales_dirty.csv"):
        return self.client.post("/api/run",headers=HEADER,json={"definition":definition or self.definition,"source":source})

    def test_example_runs_and_verifies(self):
        setup=self.client.get("/api/setup")
        self.assertEqual(setup.json()["sources"],["sales_dirty.csv"])
        result=self.run_sample()
        self.assertEqual(result.status_code,201)
        run=result.json()
        self.assertEqual(run["report"]["clean_rows"],10)
        self.assertTrue(run["report"]["gate_passed"])
        self.assertEqual(self.client.get("/api/history").json()[0]["id"],run["run_id"])
        verified=self.client.get("/api/runs/"+run["run_id"])
        self.assertTrue(verified.json()["integrity"]["verified"])

    def test_invalid_contract_never_creates_run(self):
        result=self.run_sample('{"name":"invalid"}')
        self.assertEqual(result.status_code,422)
        self.assertEqual(self.client.get("/api/history").json(),[])

    def test_validate_preserves_workspace(self):
        result=self.client.post("/api/validate",headers=HEADER,json={"definition":self.definition})
        self.assertEqual(result.status_code,200)
        self.assertEqual(result.json()["rules"],7)
        self.assertEqual(self.client.get("/api/history").json(),[])

    def test_failed_quality_gate_is_stored_and_comparable(self):
        a=self.run_sample().json()
        strict=json.loads(self.definition)
        strict["gate"]["max_rejected_fraction"]="0"
        b=self.run_sample(json.dumps(strict)).json()
        self.assertFalse(b["report"]["gate_passed"])
        delta=self.client.get("/api/compare",params={"before":a["run_id"],"after":b["run_id"]}).json()
        self.assertTrue(delta["configuration_changed"])
        self.assertTrue(delta["gate_before"])
        self.assertFalse(delta["gate_after"])

    def test_path_traversal_and_symlinks_are_denied(self):
        external=Path(self.temp.name)/"private.csv"
        external.write_text("secret\nprivate\n")
        (self.input/"linked.csv").symlink_to(external)
        self.assertEqual(self.client.get("/api/setup").json()["sources"],["sales_dirty.csv"])
        for source in ("../private.csv",str(external),"linked.csv","..\\private.csv"):
            self.assertEqual(self.run_sample(source=source).status_code,400,source)
        self.assertEqual(self.client.get("/api/history").json(),[])

    def test_cross_origin_and_untrusted_host_denied(self):
        body={"definition":self.definition,"source":"sales_dirty.csv"}
        self.assertEqual(self.client.post("/api/run",json=body).status_code,403)
        self.assertEqual(self.client.post("/api/run",json=body,headers={**HEADER,"Origin":"https://evil.example"}).status_code,403)
        self.assertEqual(self.client.get("/api/setup",headers={"Host":"evil.example"}).status_code,400)
        self.assertEqual(self.client.get("/api/history").json(),[])

    def test_tampered_run_rejected_on_read_and_compare(self):
        a=self.run_sample().json()["run_id"]
        b=self.run_sample().json()["run_id"]
        (self.workspace/"runs"/a/"clean.csv").write_text("corrupted")
        self.assertEqual(self.client.get("/api/runs/"+a).status_code,400)
        self.assertEqual(self.client.get("/api/compare",params={"before":a,"after":b}).status_code,400)

    def test_schedule_overview_omits_absolute_paths(self):
        scheduler=Scheduler(Store(self.workspace))
        scheduler.add("daily",EXAMPLES/"sales_pipeline.json",self.input/"sales_dirty.csv",60,timestamp("2026-01-01T00:00:00Z"))
        result=self.client.get("/api/schedules")
        self.assertEqual(result.status_code,200)
        self.assertEqual(result.json()[0]["name"],"daily")
        self.assertNotIn(str(self.input),result.text)
        self.assertNotIn(str(EXAMPLES),result.text)

    def test_normalize_all_variants_roundtrip_exact_decimal(self):
        from flow.config import Pipeline
        d=json.loads(self.definition)
        d["transforms"].append({"op":"rename","mapping":{"order_id":"order_key","__proto__":"literal"}})
        d["rules"].append({"id":"exact","kind":"range","column":"amount","minimum":"0.000000000000000000000123456789123456789"})
        d["rules"].append({"id":"literal","kind":"allowed","column":"status","values":["","line\nvalue","<script>literal</script>"]})
        result=self.client.post("/api/normalize",headers=HEADER,json={"definition":json.dumps(d)})
        self.assertEqual(result.status_code,200)
        normalized=result.json()["definition"]
        self.assertEqual(Pipeline.model_validate_json(normalized),Pipeline.model_validate(d))
        self.assertEqual(json.loads(normalized)["rules"][-2]["minimum"],"1.23456789123456789E-22")
        self.assertEqual(self.client.get("/api/history").json(),[])

    def test_normalize_refuses_invalid_contract_and_cross_origin(self):
        body={"definition":self.definition}
        self.assertEqual(self.client.post("/api/normalize",json=body).status_code,403)
        self.assertEqual(self.client.post("/api/normalize",headers={**HEADER,"Origin":"https://invalid.example"},json=body).status_code,403)
        bad=json.loads(self.definition);bad["gate"]["max_rejected_fraction"]="2"
        self.assertEqual(self.client.post("/api/normalize",headers=HEADER,json={"definition":json.dumps(bad)}).status_code,422)
        self.assertEqual(self.client.get("/api/history").json(),[])

    def test_request_size_and_security_headers(self):
        r=self.client.post("/api/validate",headers=HEADER,json={"definition":"x"*310000})
        self.assertEqual(r.status_code,413)
        r=self.client.get("/")
        self.assertEqual(r.headers["x-frame-options"],"DENY")
        self.assertIn("script-src 'self'",r.headers["content-security-policy"])
        self.assertEqual(r.headers["cache-control"],"no-store")

    def schedule(self, **kwargs):
        body={"name":"daily","definition":self.definition,"source":"sales_dirty.csv",
              "first_due":"2020-01-01T00:00:00Z","interval_minutes":1440}
        body.update(kwargs)
        return self.client.post("/api/schedules",headers=HEADER,json=body)

    def test_managed_schedule_lifecycle_and_snapshot(self):
        self.assertEqual(self.schedule().status_code,201)
        self.assertEqual(self.schedule().status_code,400)
        self.assertTrue(self.client.get("/api/schedules").json()[0]["managed"])
        self.assertEqual(self.client.post("/api/schedules/daily/state",headers=HEADER,json={"enabled":False}).status_code,200)
        self.assertEqual(self.client.post("/api/schedules/run-due",headers=HEADER,json={}).json(),[])
        self.assertEqual(self.client.post("/api/schedules/daily/state",headers=HEADER,json={"enabled":True}).status_code,200)
        result=self.client.post("/api/schedules/run-due",headers=HEADER,json={}).json()
        self.assertEqual(result[0]["status"],"passed")
        self.assertEqual(self.client.get("/api/schedules/daily/history").json()[0]["run_id"],result[0]["run_id"])
        self.assertEqual(self.client.post("/api/schedules/run-due",headers=HEADER,json={}).json(),[])

    def test_managed_schedule_blocks_cross_root_and_cli_mutation(self):
        self.assertEqual(self.schedule().status_code,201)
        Scheduler(Store(self.workspace)).add("cli",EXAMPLES/"sales_pipeline.json",self.input/"sales_dirty.csv",60,0)
        other=self.input.parent/"other";other.mkdir()
        with TestClient(create_app(self.workspace,other,testing=True)) as client:
            self.assertTrue(all(not x["managed"] for x in client.get("/api/schedules").json()))
            self.assertEqual(client.post("/api/schedules/daily/state",headers=HEADER,json={"enabled":False}).status_code,400)
            self.assertEqual(client.get("/api/schedules/daily/history").status_code,400)
            self.assertEqual(client.post("/api/schedules/run-due",headers=HEADER,json={}).json(),[])
        self.assertEqual(self.client.get("/api/schedules/cli/history").status_code,400)
        self.assertEqual(self.client.post("/api/schedules/cli/state",headers=HEADER,json={"enabled":False}).status_code,400)
        self.assertEqual([r["name"] for r in self.client.post("/api/schedules/run-due",headers=HEADER,json={}).json()],["daily"])
        self.assertEqual(Scheduler(Store(self.workspace)).run_due()[0]["name"],"cli")

    def test_managed_schedule_rechecks_symlink_at_execution(self):
        self.assertEqual(self.schedule(max_attempts=1).status_code,201)
        source=self.input/"sales_dirty.csv";source.unlink();source.symlink_to(EXAMPLES/"sales_dirty.csv")
        outcome=self.client.post("/api/schedules/run-due",headers=HEADER,json={}).json()[0]
        self.assertEqual(outcome["status"],"failed")
        self.assertEqual(self.client.get("/api/history").json(),[])
        self.assertEqual(self.client.get("/api/schedules/daily/history").json()[0]["error"],"Input or configuration error")

    def test_managed_schedule_validation_and_guard(self):
        for kwargs in ({"source":"../sales_dirty.csv"},{"first_due":"2020-01-01T00:00:00"},{"interval_minutes":0},
                       {"definition":"{}"},{"max_attempts":6},{"interval_minutes":True}):
            with self.subTest(kwargs=kwargs):
                self.assertIn(self.schedule(**kwargs).status_code,(400,422))
        self.assertEqual(self.client.get("/api/schedules").json(),[])
        self.assertEqual(self.client.post("/api/schedules/run-due",json={}).status_code,403)
        self.assertEqual(self.client.post("/api/schedules/run-due",headers=HEADER,json={"limit":100}).status_code,422)

if __name__=="__main__":
    unittest.main()
