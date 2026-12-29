"""Read-only analytics: snapshot lineage, reconciliation and bounded inputs."""
import contextlib
import csv
import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from flow.analytics import catalog,summarize
from flow.config import Pipeline
from flow.destination import publish
from flow.engine import run
from flow.source import load_source,DataError
from flow.store import Store,hash_file
from flow.__main__ import main

EXAMPLES=Path(__file__).resolve().parents[1]/"examples"


class AnalyticsTests(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory();self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        self.store=Store(self.root/"workspace")
        self.dest=self.root/"destination.db"

    def rows(self,name):
        with (EXAMPLES/(name+".csv")).open(newline="") as f:
            return list(csv.DictReader(f))

    def save(self,name,rows=None,*,allow_reject=False):
        pipe=Pipeline.model_validate_json((EXAMPLES/(name+"_pipeline.json")).read_text())
        path=self.root/(name+".csv")
        rows=self.rows(name) if rows is None else rows
        with path.open("w",newline="") as f:
            writer=csv.DictWriter(f,fieldnames=pipe.source.columns)
            writer.writeheader();writer.writerows(rows)
        if allow_reject:pipe=pipe.model_copy(update={"gate":pipe.gate.model_copy(update={"max_rejected_fraction":1})})
        data=load_source(path,pipe.source);result=run(data,pipe)
        self.assertTrue(result.report["gate_passed"],result.report)
        return self.store.save(pipe,data,result)["run_id"]

    def operations(self,rows=None,target="operations"):
        ident=self.save("enterprise_operations",rows)
        publish(self.store,ident,self.dest,target)
        return ident

    def incidents(self,rows=None,target="incidents",mode="merge"):
        ident=self.save("smartdesk_sla",rows)
        publish(self.store,ident,self.dest,target,mode=mode,keys=["id"] if mode=="merge" else [])
        return ident

    def summary(self,target,run_id=None):
        return summarize(self.dest,Store(self.store.root,read_only=True),target,run_id)

    def test_operations_metrics_and_negative_day_preserve_exact_cents(self):
        ident=self.operations()
        result=self.summary("operations")
        self.assertEqual(result["metrics"],{"gross_sales":"900","returns":"450","net_sales":"450","expenses":"0","purchase_receipts":"0","sale_transactions":"1","return_transactions":"1"})
        self.assertEqual([x["net_sales"] for x in result["daily"]],["900","-450"])
        self.assertEqual(result["payments"][0]["net_sales"],"450")
        self.assertEqual(result["provenance"]["run_id"],ident)

    def test_append_selects_one_snapshot_and_never_sums_overlapping_periods(self):
        old=self.operations()
        rows=self.rows("enterprise_operations")
        for row in rows:row["branch_id"]="2"
        current=self.operations(rows)
        self.assertEqual(self.summary("operations")["branch_id"],"2")
        self.assertEqual(self.summary("operations",old)["branch_id"],"1")
        self.assertEqual(self.summary("operations",current)["metrics"]["net_sales"],"450")
        self.assertEqual([r["run_id"] for r in catalog(self.dest)[0]["runs"]],[current,old])

    def test_operation_semantic_errors_rejected_even_after_quality_gate(self):
        for i,mutate in enumerate((
            lambda rows:rows+[dict(rows[0])],
            lambda rows:rows[:-1],
            lambda rows:[{**r,"amount_cents":"451"} if r["record_type"]=="period" and r["metric"]=="net_sales" else r for r in rows],
            lambda rows:[{**r,"count":"2"} if r["record_type"]=="payment_method" and r["metric"]=="returns" else r for r in rows],
            lambda rows:[{**r,"day_utc":"2026-01-03"} if r["record_type"]=="day" and r["day_utc"]=="2026-01-02" else r for r in rows],
            lambda rows:[{**r,"branch_id":"2"} if j==0 else r for j,r in enumerate(rows)],
            lambda rows:[{**r,"amount_cents":""} if r["record_type"]=="period" and r["metric"]=="expenses" else r for r in rows],
        )):
            with self.subTest(i=i):
                target=f"bad{i}";self.operations(mutate(self.rows("enterprise_operations")),target)
                with self.assertRaises(DataError):self.summary(target)

    def test_zero_activity_period_is_valid(self):
        rows=[dict(r) for r in self.rows("enterprise_operations") if r["record_type"]=="period"]
        for r in rows:
            if r["amount_cents"]:r["amount_cents"]="0"
            if r["count"]:r["count"]="0"
        self.operations(rows)
        result=self.summary("operations")
        self.assertEqual(result["metrics"]["net_sales"],"0")
        self.assertEqual((result["daily"],result["payments"]),([],[]))

    def test_integer_precision_is_preserved_beyond_javascript_safe_range(self):
        rows=self.rows("enterprise_operations");n="9007199254740993"
        for r in rows:
            if r["metric"]=="gross_sales" and r["amount_cents"]=="900":r["amount_cents"]=n
            if r["metric"]=="net_sales":
                if r["record_type"]=="period":r["amount_cents"]=str(int(n)-450)
                elif r["day_utc"]=="2026-01-01":r["amount_cents"]=n
        self.operations(rows)
        self.assertEqual(self.summary("operations")["metrics"]["gross_sales"],n)

    def test_incident_metrics_recompute_sla_and_group_by_team(self):
        ident=self.incidents()
        result=self.summary("incidents")
        self.assertEqual(result["metrics"],{"total":2,"active":2,"response_breached":1,"resolution_breached":0,"active_critical":1})
        self.assertEqual(result["statuses"]["Open"],2)
        self.assertEqual(result["teams"][1]["team"],"support")
        self.assertEqual(result["teams"][1]["response_breached"],1)
        self.assertEqual(result["provenance"]["run_id"],ident)

    def test_sla_semantic_errors_block_the_dashboard(self):
        choices=[("response_state","met"),("response_overdue_seconds","299"),
                 ("snapshot_utc","2026-01-01T12:25:00+00:00"),("created_at","2026-01-01T12:30:00+00:00"),
                 ("response_due","2025-12-31T12:00:00+00:00"),("id","01")]
        for i,(column,value) in enumerate(choices):
            with self.subTest(column=column):
                rows=self.rows("smartdesk_sla");rows[0][column]=value
                target=f"bad{i}";self.incidents(rows,target)
                with self.assertRaises(DataError):self.summary(target)

    def test_merge_refuses_old_selection_and_partial_snapshots(self):
        old=self.incidents()
        rows=self.rows("smartdesk_sla")
        rows[0]["version"]="2"
        current=self.incidents(rows)
        self.assertEqual(self.summary("incidents")["provenance"]["run_id"],current)
        with self.assertRaisesRegex(DataError,"Historical merge"):self.summary("incidents",old)
        rows[0]["version"]="3";partial=self.incidents(rows[:1])
        with self.assertRaisesRegex(DataError,"mixed lineage"):self.summary("incidents",partial)
        rows[0]["version"]="4";corrected=self.incidents(rows)
        self.assertEqual(self.summary("incidents")["provenance"]["run_id"],corrected)
        self.assertEqual(len(catalog(self.dest)[0]["runs"]),1)

    def test_append_incident_snapshots_keep_history(self):
        old=self.incidents(mode="append")
        rows=self.rows("smartdesk_sla")[:1]
        newer=self.incidents(rows,mode="append")
        self.assertEqual(self.summary("incidents",old)["metrics"]["total"],2)
        self.assertEqual(self.summary("incidents",newer)["metrics"]["total"],1)

    def test_tampered_rows_and_publication_metadata_fail(self):
        ident=self.operations()
        with sqlite3.connect(self.dest) as db:db.execute("UPDATE df_operations SET amount_cents='901' WHERE metric='gross_sales'")
        with self.assertRaisesRegex(DataError,"differ from the verified"):self.summary("operations")
        with sqlite3.connect(self.dest) as db:db.execute("UPDATE __dataflow_publications SET clean_sha='different' WHERE run_id=?",(ident,))
        with self.assertRaisesRegex(DataError,"metadata differs"):self.summary("operations")

    def test_missing_published_row_and_tampered_artifact_fail(self):
        ident=self.operations()
        with sqlite3.connect(self.dest) as db:db.execute("DELETE FROM df_operations WHERE __source_record=15")
        with self.assertRaisesRegex(DataError,"incomplete"):self.summary("operations")
        (self.store.runs/ident/"clean.csv").write_text("modified")
        with self.assertRaisesRegex(DataError,"Artifact checksum"):self.summary("operations")

    def test_partial_gate_and_dropped_input_cannot_be_published_as_full_analytics(self):
        rows=self.rows("smartdesk_sla")
        rows[0]["response_overdue_seconds"]="invalid"
        ident=self.save("smartdesk_sla",rows,allow_reject=True)
        publish(self.store,ident,self.dest,"partial",mode="merge",keys=["id"])
        with self.assertRaisesRegex(DataError,"no lost or quarantined"):self.summary("partial")

    def test_catalog_and_cli_are_read_only_and_refuse_unsupported_targets(self):
        self.assertEqual(catalog(self.dest),[])
        self.assertFalse(self.dest.exists())
        ident=self.operations()
        pipe=Pipeline.model_validate_json((EXAMPLES/"sales_pipeline.json").read_text())
        data=load_source(EXAMPLES/"sales_dirty.csv",pipe.source)
        run_id=self.store.save(pipe,data,run(data,pipe))["run_id"]
        publish(self.store,run_id,self.dest,"sales")
        self.assertEqual([x["target"] for x in catalog(self.dest)],["operations"])
        with self.assertRaisesRegex(DataError,"not a supported"):self.summary("sales")
        with self.assertRaises(DataError):self.summary("operations","f"*32)
        before=[hash_file(x) for x in (self.dest,self.store.db)]
        out=io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(main(["--workspace",str(self.store.root),"analytics","--destination",str(self.dest),"--target","operations"]),0)
        self.assertEqual(json.loads(out.getvalue())["provenance"]["run_id"],ident)
        self.assertEqual([hash_file(x) for x in (self.dest,self.store.db)],before)
        missing=self.root/"missing"
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(main(["--workspace",str(missing),"analytics","--destination",str(self.dest),"--target","operations"]),1)
        self.assertFalse(missing.exists())
