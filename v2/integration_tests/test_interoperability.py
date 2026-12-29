"""End-to-end contracts against actual version-pinned producer APIs."""
import csv
import io
import sqlite3
import tempfile
import unittest
from pathlib import Path
from exports import enterprise, smartdesk, load_upstreams
from flow.config import Pipeline
from flow.engine import run
from flow.source import load_source
from flow.store import Store
from flow.destination import publish,publication_history
from flow.analytics import summarize

EXAMPLES=Path(__file__).resolve().parents[1]/"examples"


def records(content):
    return list(csv.DictReader(io.StringIO(content.decode("utf-8"))))


class InteroperabilityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        load_upstreams()
        temp=tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.operations, cls.report=enterprise(Path(temp.name))
        cls.first,cls.latest,cls.summary=smartdesk(Path(temp.name))

    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        self.store=Store(self.root/"runs")
        self.destination=self.root/"warehouse.sqlite3"

    def process(self, name, content):
        pipe=Pipeline.model_validate_json((EXAMPLES/(name+"_pipeline.json")).read_text())
        source=self.root/(name+".csv")
        source.write_bytes(content)
        data=load_source(source,pipe.source)
        result=run(data,pipe)
        self.assertTrue(result.report["gate_passed"],result.report)
        self.assertEqual(result.report["input_rows"],result.report["clean_rows"])
        return self.store.save(pipe,data,result)["run_id"]

    def test_enterprise_api_to_warehouse_reconciles_financial_totals(self):
        self.assertEqual(records(self.operations),records((EXAMPLES/"enterprise_operations.csv").read_bytes()))
        ident=self.process("enterprise_operations",self.operations)
        result=publish(self.store,ident,self.destination,"operations")
        self.assertEqual(result["records"],15)
        with sqlite3.connect(self.destination) as db:
            totals=dict(db.execute("SELECT metric, CAST(amount_cents AS INTEGER) FROM df_operations WHERE record_type='period' AND amount_cents<>''"))
            daily=sum(x[0] for x in db.execute("SELECT CAST(amount_cents AS INTEGER) FROM df_operations WHERE record_type='day' AND metric='net_sales'"))
            self.assertEqual(totals["gross_sales"],self.report["sales_cents"])
            self.assertEqual(totals["returns"],self.report["return_cents"])
            self.assertEqual(totals["net_sales"],self.report["net_sales_cents"])
            self.assertEqual(totals["net_sales"],daily)
            self.assertEqual(db.execute("SELECT MIN(CAST(amount_cents AS INTEGER)) FROM df_operations WHERE record_type='day' AND metric='net_sales'").fetchone()[0],-450)
        self.assertTrue(publish(self.store,ident,self.destination,"operations")["replayed"])

    def test_smartdesk_api_to_warehouse_updates_sla_snapshot(self):
        self.assertEqual(records(self.latest),records((EXAMPLES/"smartdesk_sla.csv").read_bytes()))
        old=self.process("smartdesk_sla",self.first)
        current=self.process("smartdesk_sla",self.latest)
        def merge(ident):
            return publish(self.store,ident,self.destination,"incidents",mode="merge",keys=["id"])
        self.assertEqual(merge(old)["inserted"],2)
        self.assertEqual(merge(current)["updated"],2)
        self.assertTrue(merge(old)["replayed"])
        with sqlite3.connect(self.destination) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM df_incidents").fetchone()[0],self.summary["total"])
            self.assertEqual(db.execute("SELECT COUNT(*) FROM df_incidents WHERE response_state='breached'").fetchone()[0],self.summary["response_breached"])
            self.assertEqual(db.execute("SELECT MAX(CAST(response_overdue_seconds AS INTEGER)) FROM df_incidents").fetchone()[0],300)
            self.assertEqual(db.execute("SELECT DISTINCT __run_id FROM df_incidents").fetchall(),[(current,)])
        self.assertEqual(publication_history(self.destination,"incidents")["current_rows"],2)

    def test_shared_destination_separates_report_and_ticket_schemas(self):
        enterprise_run=self.process("enterprise_operations",self.operations)
        desk_run=self.process("smartdesk_sla",self.latest)
        publish(self.store,enterprise_run,self.destination,"operations")
        publish(self.store,desk_run,self.destination,"incidents",mode="merge",keys=["id"])
        with sqlite3.connect(self.destination) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM df_operations").fetchone()[0],15)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM df_incidents").fetchone()[0],2)

    def test_operational_dashboard_matches_both_producer_metrics(self):
        one=self.process("enterprise_operations",self.operations)
        two=self.process("smartdesk_sla",self.latest)
        publish(self.store,one,self.destination,"operations")
        publish(self.store,two,self.destination,"incidents",mode="merge",keys=["id"])
        operations=summarize(self.destination,self.store,"operations")
        incidents=summarize(self.destination,self.store,"incidents")
        for key,source in (("gross_sales","sales_cents"),("returns","return_cents"),("net_sales","net_sales_cents")):
            self.assertEqual(int(operations["metrics"][key]),self.report[source])
        for key in ("total","active","response_breached","resolution_breached"):
            self.assertEqual(incidents["metrics"][key],self.summary[key])
        self.assertEqual(operations["provenance"]["run_id"],one)
        self.assertEqual(incidents["provenance"]["run_id"],two)
