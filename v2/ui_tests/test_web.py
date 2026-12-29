import json
import os
import sqlite3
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

    def publication(self,run,**kwargs):
        body={"run_id":run,"target":"sales","mode":"merge","keys":["order_id"]}
        body.update(kwargs)
        return self.client.post("/api/publications",headers=HEADER,json=body)

    def test_publication_merge_and_replay_history(self):
        a=self.run_sample().json()["run_id"]
        schema=self.client.get("/api/publication-schema/"+a).json()
        self.assertIn("order_id",schema["columns"])
        self.assertTrue(schema["gate_passed"])
        self.assertEqual(self.client.get("/api/publications").json(),[])
        first=self.publication(a)
        self.assertEqual(first.status_code,201,first.text)
        self.assertEqual((first.json()["inserted"],first.json()["updated"]),(10,0))
        source=self.input/"sales_dirty.csv"
        source.write_text(source.read_text().replace("29.90","30.90"))
        b=self.run_sample().json()["run_id"]
        result=self.publication(b).json()
        self.assertEqual((result["inserted"],result["updated"]),(0,10))
        self.assertTrue(self.publication(a).json()["replayed"])
        self.assertEqual(self.client.get("/api/publications").json(),[{"target":"sales","mode":"merge","keys":["order_id"]}])
        page=self.client.get("/api/publications/sales",params={"limit":1}).json()
        self.assertEqual(page["current_rows"],10)
        self.assertEqual(page["items"][0]["run_id"],b)
        older=self.client.get("/api/publications/sales",params={"before":page["next_before"]}).json()
        self.assertEqual(older["items"][0]["run_id"],a)
        with sqlite3.connect(self.workspace/"managed-publications.sqlite3") as conn:
            self.assertEqual(conn.execute("SELECT amount FROM df_sales WHERE order_id='S100'").fetchone(),("30.90",))

    def test_publication_guard_and_no_arbitrary_destination(self):
        a=self.run_sample().json()["run_id"]
        body={"run_id":a,"target":"sales"}
        self.assertEqual(self.client.post("/api/publications",json=body).status_code,403)
        self.assertEqual(self.client.post("/api/publications",headers={**HEADER,"Origin":"https://invalid.example"},json=body).status_code,403)
        self.assertEqual(self.publication(a,destination="../outside.db").status_code,422)
        self.assertEqual(self.publication(a,target="../outside").status_code,422)
        self.assertEqual(self.publication(a,keys=[]).status_code,400)
        self.assertFalse((self.workspace/"managed-publications.sqlite3").exists())

    def test_failed_gate_and_tampered_artifacts_never_publish(self):
        strict=json.loads(self.definition);strict["gate"]["max_rejected_fraction"]="0"
        failed=self.run_sample(json.dumps(strict)).json()["run_id"]
        self.assertFalse(self.client.get("/api/publication-schema/"+failed).json()["gate_passed"])
        self.assertEqual(self.publication(failed).status_code,400)
        a=self.run_sample().json()["run_id"]
        (self.workspace/"runs"/a/"clean.csv").write_text("tampered")
        self.assertEqual(self.client.get("/api/publication-schema/"+a).status_code,400)
        self.assertEqual(self.publication(a).status_code,400)
        self.assertFalse((self.workspace/"managed-publications.sqlite3").exists())

    def test_publication_failed_initial_transaction_can_retry(self):
        a=self.run_sample().json()["run_id"]
        self.assertEqual(self.publication(a,keys=["region"]).status_code,400)
        self.assertEqual(self.client.get("/api/publications").json(),[])
        self.assertEqual(self.publication(a).status_code,201)
        self.assertEqual(self.publication(a,mode="append",keys=[]).status_code,400)

    def test_managed_destination_rejects_links_and_unrelated_database(self):
        a=self.run_sample().json()["run_id"]
        outside=Path(self.temp.name)/"outside.db"
        with sqlite3.connect(outside) as conn:conn.execute("CREATE TABLE existing (id INT)")
        dest=self.workspace/"managed-publications.sqlite3"
        dest.symlink_to(outside)
        self.assertEqual(self.publication(a).status_code,400)
        self.assertEqual(self.client.get("/api/publications").status_code,400)
        dest.unlink();os.link(outside,dest)
        self.assertEqual(self.publication(a).status_code,400)
        dest.unlink();shutil.copy(outside,dest)
        self.assertEqual(self.publication(a).status_code,400)
        with sqlite3.connect(dest) as conn:
            self.assertEqual(conn.execute("SELECT name FROM sqlite_master").fetchall(),[("existing",)])


    def test_cross_project_presets_and_schema_drift(self):
        setup=self.client.get("/api/setup").json()
        self.assertEqual([p["source"] for p in setup["presets"]],
                         ["sales_dirty.csv","enterprise_operations.csv","smartdesk_sla.csv"])
        for preset in setup["presets"][1:]:
            source=self.input/preset["source"]
            shutil.copy(EXAMPLES/preset["source"],source)
            normalized=self.client.post("/api/normalize",headers=HEADER,json={"definition":preset["definition"]})
            self.assertEqual(normalized.status_code,200,normalized.text)
            draft=json.loads(normalized.json()["definition"])
            self.assertTrue(draft["source"]["columns"])
            result=self.run_sample(normalized.json()["definition"],preset["source"])
            self.assertEqual(result.status_code,201,result.text)
            self.assertTrue(result.json()["report"]["gate_passed"])
            first,*rows=source.read_text().splitlines()
            source.write_text(first+",unexpected\n"+"\n".join(row+",private" for row in rows)+"\n")
            failure=self.run_sample(preset["definition"],preset["source"])
            self.assertEqual(failure.status_code,400,failure.text)
            self.assertIn("Source schema mismatch",failure.text)
        self.assertEqual(len(self.client.get("/api/history").json()),2)

    def test_analytics_summary_is_scoped_to_managed_publication(self):
        self.assertEqual(self.client.get("/api/analytics").json(),[])
        self.assertFalse((self.workspace/"managed-publications.sqlite3").exists())
        for name,target,mode,keys,metric,expected in (
            ("enterprise_operations","operations","append",[],"net_sales","450"),
            ("smartdesk_sla","incidents","merge",["id"],"response_breached",1),
        ):
            source=name+".csv";shutil.copy(EXAMPLES/source,self.input)
            run=self.run_sample((EXAMPLES/(name+"_pipeline.json")).read_text(),source)
            self.assertEqual(run.status_code,201,run.text)
            ident=run.json()["run_id"]
            pub=self.client.post("/api/publications",headers=HEADER,json={"run_id":ident,"target":target,"mode":mode,"keys":keys})
            self.assertEqual(pub.status_code,201,pub.text)
            data=self.client.get("/api/analytics/"+target,params={"run_id":ident})
            self.assertEqual(data.status_code,200,data.text)
            self.assertEqual(data.json()["metrics"][metric],expected)
            self.assertEqual(data.json()["provenance"]["run_id"],ident)
            self.assertEqual(data.headers["cache-control"],"no-store")
        self.assertEqual({x["kind"] for x in self.client.get("/api/analytics").json()},{"operations","incidents"})
        self.assertEqual(self.client.get("/api/analytics/operations",params={"run_id":"../private"}).status_code,422)

    def test_analytics_tampering_and_unrelated_destination_are_refused(self):
        source="enterprise_operations.csv";shutil.copy(EXAMPLES/source,self.input)
        ident=self.run_sample((EXAMPLES/"enterprise_operations_pipeline.json").read_text(),source).json()["run_id"]
        response=self.client.post("/api/publications",headers=HEADER,json={"run_id":ident,"target":"operations","mode":"append","keys":[]})
        self.assertEqual(response.status_code,201,response.text)
        with sqlite3.connect(self.workspace/"managed-publications.sqlite3") as db:
            db.execute("UPDATE df_operations SET amount_cents='999' WHERE metric='net_sales'")
        r=self.client.get("/api/analytics/operations")
        self.assertEqual(r.status_code,400)
        self.assertIn("differ from the verified",r.text)
        outside=Path(self.temp.name)/"another.db"
        with sqlite3.connect(outside) as db:db.execute("CREATE TABLE unrelated(x)")
        (self.workspace/"managed-publications.sqlite3").unlink()
        (self.workspace/"managed-publications.sqlite3").symlink_to(outside)
        self.assertEqual(self.client.get("/api/analytics").status_code,400)


if __name__=="__main__":
    unittest.main()
