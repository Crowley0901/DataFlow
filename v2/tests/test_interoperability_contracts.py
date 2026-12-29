"""Self-contained checks for bundled contracts and additive schema features."""
import csv
import io
import tempfile
import unittest
from pathlib import Path
from pydantic import ValidationError
from flow.config import Pipeline
from flow.engine import run, typed
from flow.source import load_source, DataError
from flow.store import Store
from flow.destination import publish

EXAMPLES=Path(__file__).resolve().parents[1]/"examples"


def definition(name):
    return Pipeline.model_validate_json((EXAMPLES/(name+"_pipeline.json")).read_text())


class ContractTests(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)

    def evaluate(self,name,text=None):
        p=definition(name)
        path=EXAMPLES/(name+".csv")
        if text is not None:
            path=self.root/"input.csv"
            path.write_text(text)
        data=load_source(path,p.source)
        return p,data,run(data,p)

    def test_real_examples_pass_without_modifying_values(self):
        for name,total in (("enterprise_operations",15),("smartdesk_sla",2)):
            with self.subTest(name=name):
                p,data,result=self.evaluate(name)
                self.assertTrue(result.report["gate_passed"])
                self.assertEqual(result.report["clean_rows"],total)
                self.assertEqual(result.clean,[{"__source_record":n,**row} for n,row in data.rows])

    def test_drift_missing_extra_reordered_headers_refused(self):
        for name in ("enterprise_operations","smartdesk_sla"):
            original=list(csv.reader(io.StringIO((EXAMPLES/(name+".csv")).read_text())))
            for mode in ("missing","extra","reordered"):
                with self.subTest(name=name,mode=mode):
                    if mode=="missing": rows=[row[:-1] for row in original]
                    elif mode=="extra": rows=[original[0]+["unexpected_private_field"]]+[row+["private"] for row in original[1:]]
                    else: rows=[[row[1],row[0],*row[2:]] for row in original]
                    out=io.StringIO()
                    csv.writer(out).writerows(rows)
                    with self.assertRaisesRegex(DataError,"Source schema mismatch"):
                        self.evaluate(name,out.getvalue())

    def test_old_contract_serialization_preserved(self):
        p=Pipeline.model_validate_json((EXAMPLES/"sales_pipeline.json").read_text())
        self.assertEqual(p.model_dump(mode="json")["source"],{"kind":"csv","sheet":None,"table":None})
        data=load_source(EXAMPLES/"sales_dirty.csv",p.source)
        self.assertTrue(run(data,p).report["gate_passed"])

    def test_schema_must_have_distinct_columns(self):
        p=definition("enterprise_operations").model_dump(mode="json")
        p["source"]["columns"]=["branch_id","branch_id"]
        with self.assertRaises(ValidationError):Pipeline.model_validate(p)

    def test_timestamp_timezone_and_calendar_validation(self):
        for good in ("2026-01-01T12:00:00Z","2026-02-28T23:59:59.123456+00:00","2026-01-01T00:00:00-06:00",""):
            with self.subTest(good=good):self.assertTrue(typed(good,"datetime_iso"))
        for bad in ("2026-02-30T00:00:00Z","2026-01-01","2026-01-01T12:00:00",
                    "2026-01-01 12:00:00Z","2026-01-01T12:00:00+01:99",
                    "2026-01-01T12:00:00+24:00","2026-01-01T24:00:00Z","2026-01-01T12:00:00.1234567Z"):
            with self.subTest(bad=bad):self.assertFalse(typed(bad,"datetime_iso"))

    def test_duplicate_ticket_ids_fail_gate_and_publication(self):
        original=(EXAMPLES/"smartdesk_sla.csv").read_text()
        p,data,result=self.evaluate("smartdesk_sla",original+original.splitlines()[1]+"\n")
        self.assertEqual(result.report["rejected_rows"],2)
        self.assertFalse(result.report["gate_passed"])
        store=Store(self.root/"runs")
        ident=store.save(p,data,result)["run_id"]
        with self.assertRaisesRegex(DataError,"quality gate"):
            publish(store,ident,self.root/"destination.db","tickets",mode="merge",keys=["id"])
        self.assertFalse((self.root/"destination.db").exists())

    def test_invalid_timestamp_and_negative_overdue_are_quarantined(self):
        sample=(EXAMPLES/"smartdesk_sla.csv").read_text()
        invalid=sample.replace("2026-01-01T12:15:00.000000+00:00","2026-02-30T12:15:00Z").replace(",breached,300,",",breached,-1,")
        _,_,result=self.evaluate("smartdesk_sla",invalid)
        self.assertFalse(result.report["gate_passed"])
        self.assertEqual(result.report["rejected_rows"],1)
        self.assertEqual(set(result.quarantine[0]["__rule_ids"].split(";")),{"response_due-type","response_overdue_seconds-range"})
