import sqlite3
import tempfile
import unittest
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from flow.config import Pipeline
from flow.source import load_source,DataError
from flow.engine import run
from flow.store import Store,hash_file
from flow.destination import publish

class DestinationTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);self.store=Store(self.root/"workspace");self.dest=self.root/"destination.sqlite3"
        self.count=0
    def save(self,text="id,name\n1,a\n2,b\n",gate=None):
        file=self.root/"data.csv";file.write_text(text)
        p=Pipeline.model_validate({"name":"demo","source":{"kind":"csv"},"rules":[{"id":"req","kind":"required","columns":["id"]}],"gate":gate or {"max_rejected_fraction":0,"min_clean_rows":1}})
        d=load_source(file,p.source);r=run(d,p);return self.store.save(p,d,r)["run_id"]
    def rows(self):
        with sqlite3.connect(self.dest) as db:return db.execute("SELECT id,name FROM df_sales ORDER BY id").fetchall()
    def test_publish(self):
        id=self.save();r=publish(self.store,id,self.dest,"sales")
        self.assertEqual(r["records"],2);self.assertFalse(r["replayed"]);self.assertEqual(self.rows(),[("1","a"),("2","b")])
    def test_replay_same_and_equivalent_run(self):
        a=self.save();b=self.save()
        publish(self.store,a,self.dest,"sales")
        r=publish(self.store,b,self.dest,"sales")
        self.assertTrue(r["replayed"]);self.assertEqual(r["run_id"],a);self.assertEqual(len(self.rows()),2)
    def test_append_new_data(self):
        a=self.save();b=self.save("id,name\n3,c\n")
        publish(self.store,a,self.dest,"sales");publish(self.store,b,self.dest,"sales")
        self.assertEqual(self.rows(),[("1","a"),("2","b"),("3","c")])
    def test_gate_failure_leaves_no_db(self):
        a=self.save(gate={"max_rejected_fraction":0,"min_clean_rows":3})
        with self.assertRaises(DataError):publish(self.store,a,self.dest,"sales")
        self.assertFalse(self.dest.exists())
    def test_tamper_rejected(self):
        a=self.save();(self.store.runs/a/"clean.csv").write_text("bad")
        with self.assertRaises(DataError):publish(self.store,a,self.dest,"sales")
    def test_existing_source_is_untouched(self):
        with sqlite3.connect(self.dest) as db:db.execute("CREATE TABLE unrelated(x)")
        before=hash_file(self.dest)
        with self.assertRaises(DataError):publish(self.store,self.save(),self.dest,"sales")
        self.assertEqual(hash_file(self.dest),before)
    def test_schema_mismatch_no_partial_rows(self):
        a=self.save();publish(self.store,a,self.dest,"sales")
        b=self.save("id,other\n3,c\n")
        with self.assertRaises(DataError):publish(self.store,b,self.dest,"sales")
        self.assertEqual(len(self.rows()),2)
    def test_invalid_target_and_protected_path(self):
        a=self.save()
        for target in ["x;DROP", "sqlite_master", "1x"]:
            with self.subTest(target=target),self.assertRaises(DataError):publish(self.store,a,self.dest,target)
        with self.assertRaises(DataError):publish(self.store,a,self.store.db,"sales")
    def test_concurrent_same_run(self):
        a=self.save()
        # Initialize the dedicated destination so the two writers contend on a known DB.
        publish(self.store,self.save("id,name\n3,c\n"),self.dest,"sales")
        with ThreadPoolExecutor(max_workers=2) as p:
            results=list(p.map(lambda _:publish(self.store,a,self.dest,"sales"),range(2)))
        self.assertEqual(sorted(r["replayed"] for r in results),[False,True]);self.assertEqual(len(self.rows()),3)
if __name__=="__main__":unittest.main()
