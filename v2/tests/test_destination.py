import sqlite3
import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from flow.config import Pipeline
from flow.source import load_source,DataError
from flow.engine import run
from flow.store import Store,hash_file
from flow.destination import publish,publication_history,MARKER,LEGACY_MARKER
from flow.__main__ import main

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

    def merge(self,run_id,keys=("id",),target="sales"):
        return publish(self.store,run_id,self.dest,target,mode="merge",keys=keys)

    def test_merge_updates_existing_and_preserves_absent_keys_and_lineage(self):
        a=self.save()
        self.assertEqual(self.merge(a)["inserted"],2)
        b=self.save("id,name\n1,updated\n3,new\n")
        r=self.merge(b)
        self.assertEqual((r["records"],r["inserted"],r["updated"]),(2,1,1))
        self.assertEqual(self.rows(),[("1","updated"),("2","b"),("3","new")])
        with sqlite3.connect(self.dest) as db:
            self.assertEqual(db.execute("SELECT id,__run_id,__source_record FROM df_sales ORDER BY id").fetchall(),[("1",b,1),("2",a,2),("3",b,2)])
        history=publication_history(self.dest,"sales")
        self.assertEqual(history["current_rows"],3)
        self.assertEqual(history["mode"],"merge")
        self.assertEqual(history["keys"],["id"])
        self.assertEqual(history["items"][0]["updated"],1)

    def test_merge_replay_old_run_never_overwrites_newer_state(self):
        a=self.save();self.merge(a)
        b=self.save("id,name\n1,later\n");self.merge(b)
        same=self.save()
        replay=self.merge(same)
        self.assertTrue(replay["replayed"]);self.assertEqual(replay["run_id"],a)
        self.assertEqual(self.rows(),[("1","later"),("2","b")])
        self.assertEqual(len(publication_history(self.dest,"sales")["items"]),2)

    def test_composite_keys_case_sensitive(self):
        a=self.save("id,name,region\n1,first,CR\n1,other,US\n1,lower,cr\n")
        self.merge(a,("id","region"))
        b=self.save("id,name,region\n1,revised,US\n2,second,US\n")
        r=self.merge(b,("id","region"))
        self.assertEqual((r["inserted"],r["updated"]),(1,1))
        with sqlite3.connect(self.dest) as db:
            self.assertEqual(db.execute("SELECT name,region FROM df_sales ORDER BY id,region").fetchall(),[("first","CR"),("revised","US"),("lower","cr"),("second","US")])

    def test_duplicate_batch_key_rejects_entire_transaction(self):
        self.merge(self.save())
        original=hash_file(self.dest)
        invalid=self.save("id,name\n1,changed\n3,first\n3,second\n")
        with self.assertRaisesRegex(DataError,"Duplicate business key"):self.merge(invalid)
        self.assertEqual(self.rows(),[("1","a"),("2","b")])
        self.assertEqual(hash_file(self.dest),original)
        self.assertEqual(len(publication_history(self.dest,"sales")["items"]),1)

    def test_blank_composite_key_rejected(self):
        a=self.save("id,name,region\n1,good,CR\n2,blank, \n")
        with self.assertRaisesRegex(DataError,"Blank business key"):self.merge(a,("id","region"))
        with sqlite3.connect(self.dest) as db:
            self.assertEqual(db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall(),[])

    def test_target_mode_and_keys_cannot_be_changed(self):
        a=self.save();self.merge(a)
        with self.assertRaisesRegex(DataError,"mode or business keys"):publish(self.store,a,self.dest,"sales")
        with self.assertRaisesRegex(DataError,"mode or business keys"):self.merge(a,("name",))
        with self.assertRaisesRegex(DataError,"Every business key"):self.merge(a,("missing",),target="other")
        for keys in ((),("id","id"),"id"):
            with self.assertRaises(DataError):self.merge(a,keys)
        with self.assertRaises(DataError):publish(self.store,a,self.dest,"other",keys=["id"])
        self.assertEqual(self.rows(),[("1","a"),("2","b")])

    def test_merge_schema_changes_and_failed_gate_refused(self):
        self.merge(self.save())
        with self.assertRaisesRegex(DataError,"schema differs"):
            self.merge(self.save("id,other\n3,c\n"))
        with self.assertRaisesRegex(DataError,"quality gate"):
            self.merge(self.save(gate={"min_clean_rows":3,"max_rejected_fraction":0}))
        self.assertEqual(self.rows(),[("1","a"),("2","b")])

    def test_concurrent_merge_retries_remain_idempotent(self):
        self.merge(self.save())
        b=self.save("id,name\n1,new\n")
        with ThreadPoolExecutor(max_workers=2) as pool:
            results=list(pool.map(lambda _:self.merge(b),range(2)))
        self.assertEqual(sorted(x["replayed"] for x in results),[False,True])
        self.assertTrue(all(x["updated"]==1 for x in results))
        self.assertEqual(self.rows(),[("1","new"),("2","b")])

    def test_legacy_append_destination_migrates_and_old_marker_removed(self):
        with sqlite3.connect(self.dest) as conn:
            conn.executescript("""
                CREATE TABLE dataflow_destination_v1(version INTEGER PRIMARY KEY CHECK(version=1));
                INSERT INTO dataflow_destination_v1 VALUES(1);
                CREATE TABLE __dataflow_tables(target TEXT PRIMARY KEY,columns_json TEXT NOT NULL);
                CREATE TABLE __dataflow_publications(target TEXT NOT NULL REFERENCES __dataflow_tables(target),
                  source_sha TEXT NOT NULL,config_sha TEXT NOT NULL,run_id TEXT NOT NULL,records INTEGER NOT NULL,
                  clean_sha TEXT NOT NULL,PRIMARY KEY(target,source_sha,config_sha),UNIQUE(target,run_id));
                CREATE TABLE df_sales(__run_id TEXT NOT NULL,__source_record INTEGER NOT NULL,id TEXT NOT NULL,name TEXT NOT NULL,
                  PRIMARY KEY(__run_id,__source_record));
                INSERT INTO __dataflow_tables VALUES('df_sales','["id","name"]');
                INSERT INTO df_sales VALUES('old',1,'0','old');
                INSERT INTO __dataflow_publications VALUES('df_sales','old-src','old-config','old',1,'old-clean');
            """)
        original=hash_file(self.dest)
        history=publication_history(self.dest,"sales")
        self.assertEqual(history["items"][0]["inserted"],1)
        self.assertIsNone(history["items"][0]["published_at"])
        self.assertEqual(hash_file(self.dest),original)
        a=self.save()
        # Failed mode change must not partially migrate the legacy database.
        with self.assertRaises(DataError): self.merge(a)
        self.assertEqual(hash_file(self.dest),original)
        publish(self.store,a,self.dest,"sales")
        self.assertEqual(self.rows(),[("0","old"),("1","a"),("2","b")])
        self.merge(a,target="merged")
        with sqlite3.connect(self.dest) as db:
            names={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertIn(MARKER,names);self.assertNotIn(LEGACY_MARKER,names)
        history=publication_history(self.dest,"sales")
        self.assertEqual(history["mode"],"append")
        self.assertEqual(history["items"][-1]["inserted"],1)

    def test_publication_history_is_read_only_paged_and_requires_managed_target(self):
        missing=self.root/"missing.db"
        with self.assertRaises(DataError):publication_history(missing,"sales")
        self.assertFalse(missing.exists())
        for i in range(3):
            self.merge(self.save(f"id,name\n{i},value\n"))
        before=hash_file(self.dest)
        a=publication_history(self.dest,"sales",limit=2)
        b=publication_history(self.dest,"sales",limit=2,before=a["next_before"])
        self.assertEqual((len(a["items"]),len(b["items"])),(2,1))
        self.assertIsNone(b["next_before"])
        self.assertEqual(a["current_rows"],3)
        self.assertEqual(hash_file(self.dest),before)
        with self.assertRaises(DataError):publication_history(self.dest,"other")
        with self.assertRaises(DataError):publication_history(self.dest,"sales",limit=0)

    def test_cli_merge_and_publication_history(self):
        a=self.save()
        out=io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(main(["--workspace",str(self.store.root),"publish",a,"--destination",str(self.dest),"--target","sales","--mode","merge","--key","id"]),0)
        self.assertEqual(json.loads(out.getvalue())["mode"],"merge")
        out=io.StringIO();unused=self.root/"unneeded-workspace"
        with contextlib.redirect_stdout(out):
            self.assertEqual(main(["--workspace",str(unused),"publication-history","--destination",str(self.dest),"--target","sales"]),0)
        self.assertFalse(unused.exists())
        self.assertEqual(json.loads(out.getvalue())["current_rows"],2)

if __name__=="__main__":unittest.main()
