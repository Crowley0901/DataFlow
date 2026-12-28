import contextlib
import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from openpyxl import Workbook
from pydantic import ValidationError
from flow.config import Pipeline,Source
from flow.source import DataError,load_source
from flow.engine import run
from flow.store import Store,ARTIFACTS,hash_file
from flow.__main__ import main

def pipeline(rules=None,transforms=None,gate=None,name="test"):
    return Pipeline.model_validate({
        "name":name,"source":{"kind":"csv"},
        "rules":rules or [{"id":"required","kind":"required","columns":["id"]}],
        "transforms":transforms or [],
        "gate":gate or {"max_rejected_fraction":"1","min_clean_rows":0}
    })

class TestPipeline(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)

    def csv(self,contents,filename="source.csv"):
        p=self.root/filename
        p.write_text(contents,encoding="utf-8")
        return p

    def dataset(self,contents):
        return load_source(self.csv(contents),Source(kind="csv"))

    def test_example_conservation(self):
        base=Path(__file__).resolve().parents[1]/"examples"
        pipe=Pipeline.model_validate_json((base/"sales_pipeline.json").read_text())
        result=run(load_source(base/"sales_dirty.csv",pipe.source),pipe)
        r=result.report
        self.assertEqual((r["input_rows"],r["clean_rows"],r["rejected_rows"],r["dropped_rows"],r["warning_rows"]),(13,10,2,1,2))
        self.assertTrue(r["gate_passed"])
        self.assertEqual([x["__source_record"] for x in result.quarantine],[5,6])
        self.assertEqual(result.dropped[0]["__source_record"],4)

    def test_csv_multiline_and_bom(self):
        data=self.dataset('\ufeffid,note\n1,"two\nlines"\n2,ok\n')
        self.assertEqual(data.rows[0],(1,{"id":"1","note":"two\nlines"}))

    def test_duplicate_header(self):
        with self.assertRaises(DataError): self.dataset("id,id\n1,2\n")

    def test_reserved_header(self):
        with self.assertRaises(DataError): self.dataset("id,__source_record\n1,2\n")

    def test_malformed_csv(self):
        for value in ('id,x\n1,"bad\n','id,x\n1\n','id\n1,2\n'):
            with self.subTest(value=value),self.assertRaises(DataError): self.dataset(value)

    def test_row_bound(self):
        with patch("flow.source.MAX_ROWS",2),self.assertRaises(DataError):
            self.dataset("id\n1\n2\n3\n")

    def test_cell_bound(self):
        with patch("flow.source.MAX_CELL",4),self.assertRaises(DataError):
            self.dataset("id\n12345\n")

    def test_missing_and_multi_rule_errors(self):
        data=self.dataset("id,x\n ,no\n2,no\n3,4\n")
        p=pipeline(rules=[{"id":"r","kind":"required","columns":["id"]},{"id":"t","kind":"type","column":"x","data_type":"integer"},{"id":"l","kind":"range","column":"x","minimum":0}])
        r=run(data,p)
        self.assertEqual(len(r.quarantine),2)
        self.assertEqual(r.quarantine[0]["__rule_ids"],"r;t;l")
        self.assertEqual(r.quarantine[1]["__rule_ids"],"t;l")

    def test_warnings_do_not_reject(self):
        p=pipeline(rules=[{"id":"w","kind":"allowed","column":"x","values":["ok"],"severity":"warning"}])
        r=run(self.dataset("id,x\n1,bad\n2,ok\n"),p)
        self.assertEqual(len(r.clean),2)
        self.assertEqual(r.warnings,[{"source_record":1,"rule_ids":["w"]}])

    def test_unique_composite_all_conflicts(self):
        p=pipeline(rules=[{"id":"u","kind":"unique","columns":["id","x"]}])
        r=run(self.dataset("id,x\n1,a\n1,b\n1,a\n1,\n1,\n"),p)
        self.assertEqual([x["__source_record"] for x in r.quarantine],[1,3])

    def test_iso_dates(self):
        p=pipeline(rules=[{"id":"d","kind":"type","column":"x","data_type":"date_iso"}])
        r=run(self.dataset("id,x\n1,2024-02-29\n2,2025-02-29\n3,20250101\n4,\n"),p)
        self.assertEqual([x["__source_record"] for x in r.quarantine],[2,3])

    def test_decimal_exact(self):
        p=pipeline(rules=[{"id":"d","kind":"range","column":"x","minimum":"0.10","maximum":"0.30"}])
        r=run(self.dataset("id,x\n1,0.10\n2,0.30\n3,0.3000000001\n4,NaN\n5,1e-1\n"),p)
        self.assertEqual([x["__source_record"] for x in r.quarantine],[3,4,5])

    def test_deduplication_trace_counts_removed_records(self):
        data=self.dataset("id,value\n1,a\n2,a\n3,b\n")
        result=run(data,pipeline(transforms=[{"op":"deduplicate","columns":["value"]}]))
        trace=result.report["transforms"][0]
        self.assertEqual((trace["input_rows"],trace["output_rows"],trace["changed"],trace["changed_unit"]),(3,2,1,"records"))

    def test_transform_order_and_no_mutation(self):
        data=self.dataset("id,value\n1, A \n2,a\n3,\n")
        transforms=[{"op":"rename","mapping":{"value":"x"}},{"op":"trim","columns":["x"]},{"op":"case","columns":["x"],"style":"lower"},{"op":"fill","column":"x","value":"unknown"},{"op":"deduplicate","columns":["x"]}]
        r=run(data,pipeline(transforms=transforms))
        self.assertEqual(r.columns,["id","x"])
        self.assertEqual([x["x"] for x in r.clean],["a","unknown"])
        self.assertEqual(r.dropped[0]["__source_record"],2)
        self.assertEqual(data.rows[0][1]["value"]," A ")

    def test_bad_rename(self):
        with self.assertRaises(DataError):
            run(self.dataset("id,x\n1,a\n"),pipeline(transforms=[{"op":"rename","mapping":{"x":"id"}}]))

    def test_missing_column(self):
        with self.assertRaises(DataError):
            run(self.dataset("id\n1\n"),pipeline(transforms=[{"op":"trim","columns":["none"]}]))

    def test_no_executable_expressions(self):
        with self.assertRaises(ValidationError):
            pipeline(transforms=[{"op":"python","code":"print(1)"}])

    def test_duplicate_rule_ids(self):
        rule={"id":"d","kind":"required","columns":["id"]}
        with self.assertRaises(ValidationError): pipeline(rules=[rule,rule])

    def test_gate_reject_and_minimum(self):
        data=self.dataset("id,x\n1,bad\n2,1\n")
        rules=[{"id":"n","kind":"type","column":"x","data_type":"integer"}]
        self.assertFalse(run(data,pipeline(rules,gate={"max_rejected_fraction":0,"min_clean_rows":0})).report["gate_passed"])
        self.assertFalse(run(data,pipeline(rules,gate={"max_rejected_fraction":1,"min_clean_rows":2})).report["gate_passed"])

    def test_xlsx_sheet_and_blanks(self):
        p=self.root/"source.xlsx"
        wb=Workbook();wb.active.append(["ignore"]);ws=wb.create_sheet("Data");ws.append(["id","x"]);ws.append([1,"a"]);ws.append([2]);wb.save(p);wb.close()
        data=load_source(p,Source(kind="xlsx",sheet="Data"))
        self.assertEqual(data.rows[1],(2,{"id":"2","x":""}))
        with self.assertRaises(DataError):load_source(p,Source(kind="xlsx",sheet="Absent"))

    def test_xlsx_formula_rejected(self):
        p=self.root/"source.xlsx";wb=Workbook();ws=wb.active;ws.append(["id","x"]);ws.append([1,"=1+1"]);wb.save(p);wb.close()
        with self.assertRaises(DataError):load_source(p,Source(kind="xlsx"))

    def db(self,sql):
        p=self.root/"source.db"
        with sqlite3.connect(p) as c:c.executescript(sql)
        return p

    def test_sqlite_order_and_read_only(self):
        p=self.db("CREATE TABLE t(id INTEGER PRIMARY KEY,x TEXT); INSERT INTO t VALUES(5,'b'),(1,'a');")
        before=hash_file(p)
        d=load_source(p,Source(kind="sqlite",table="t"))
        self.assertEqual([r[1]["id"] for r in d.rows],["1","5"])
        self.assertEqual(hash_file(p),before)

    def test_sqlite_requires_key_and_no_views(self):
        p=self.db("CREATE TABLE t(x TEXT);CREATE VIEW v AS SELECT * FROM t;")
        for table in ["t","v","missing","sqlite_master"]:
            with self.subTest(table=table),self.assertRaises(DataError):load_source(p,Source(kind="sqlite",table=table))

    def test_sqlite_null_key(self):
        p=self.db("CREATE TABLE t(id TEXT PRIMARY KEY);INSERT INTO t VALUES(NULL);")
        with self.assertRaises(DataError):load_source(p,Source(kind="sqlite",table="t"))

    def test_history_verify_determinism(self):
        p=pipeline();d=self.dataset("id\n1\n")
        s=Store(self.root/"work")
        a=s.save(p,d,run(d,p));b=s.save(p,d,run(d,p))
        self.assertEqual(len(s.history()),2)
        self.assertTrue(s.verify(a["run_id"])["verified"])
        self.assertEqual(a["manifest"]["sha256"],b["manifest"]["sha256"])
        self.assertEqual(len(a["manifest"]["sha256"]),len(ARTIFACTS))

    def test_tamper_artifact(self):
        p=pipeline();d=self.dataset("id\n1\n");s=Store(self.root/"work");a=s.save(p,d,run(d,p))
        (Path(a["path"])/"clean.csv").write_text("changed")
        with self.assertRaises(DataError):s.verify(a["run_id"])

    def test_tamper_manifest(self):
        p=pipeline();d=self.dataset("id\n1\n");s=Store(self.root/"work");a=s.save(p,d,run(d,p))
        (Path(a["path"])/"manifest.json").write_text("{}")
        with self.assertRaises(DataError):s.verify(a["run_id"])

    def test_compare_and_config_change(self):
        p=pipeline();d=self.dataset("id\n1\n");s=Store(self.root/"work");a=s.save(p,d,run(d,p))
        d2=self.dataset("id\n1\n2\n")
        p2=pipeline(gate={"max_rejected_fraction":0,"min_clean_rows":1})
        b=s.save(p2,d2,run(d2,p2));c=s.compare(a["run_id"],b["run_id"])
        self.assertEqual(c["delta"]["clean_rows"],1)
        self.assertTrue(c["source_changed"]);self.assertTrue(c["configuration_changed"])
        other=pipeline(name="other");e=s.save(other,d,run(d,other))
        with self.assertRaises(DataError):s.compare(a["run_id"],e["run_id"])

    def test_cli_gate_and_invalid_config(self):
        p=self.root/"pipeline.json";p.write_text(pipeline(gate={"max_rejected_fraction":0,"min_clean_rows":2}).model_dump_json())
        d=self.csv("id\n1\n")
        with contextlib.redirect_stdout(io.StringIO()) as output,contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(main(["--workspace",str(self.root/"cli"),"run","--pipeline",str(p),"--source",str(d)]),3)
            info=json.loads(output.getvalue())
            self.assertFalse(info["gate_passed"])
            self.assertEqual(main(["--workspace",str(self.root/"cli"),"verify",info["run_id"]]),0)
            p.write_text("{}")
            self.assertEqual(main(["validate","--pipeline",str(p)]),2)

if __name__=="__main__":unittest.main()
