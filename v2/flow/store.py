"""Atomic run artifact publication and a local SQLite history index."""
import csv
import hashlib
import html
import json
import os
import re
import shutil
import sqlite3
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path

from . import __version__
from .config import Pipeline
from .engine import Result
from .source import Dataset, DataError

ARTIFACTS=("clean.csv","quarantine.csv","dropped.jsonl","warnings.jsonl","report.json","pipeline.json","report.html")
RUN_ID=re.compile(r"^[a-f0-9]{32}$")

def canonical(value):
    return json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(",",":")).encode("utf-8")+b"\n"

def digest(data):
    return hashlib.sha256(data).hexdigest()

def hash_file(path):
    h=hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda:handle.read(65536),b""):
            h.update(chunk)
    return h.hexdigest()

def write_json(path,value):
    path.write_bytes(canonical(value))

def write_jsonl(path,rows):
    with path.open("wb") as handle:
        for row in rows:
            handle.write(canonical(row))

def write_csv(path,fields,records):
    with path.open("w",encoding="utf-8",newline="") as handle:
        writer=csv.DictWriter(handle,fieldnames=fields,lineterminator="\n")
        writer.writeheader()
        writer.writerows(records)

def render_html(result):
    """Self-contained, safe-text HTML for an offline report, not a dataset viewer."""
    r=result.report
    esc=lambda v:html.escape(str(v),quote=True)
    cards=[("Input records",r["input_rows"]),("Clean",r["clean_rows"]),("Quarantined",r["rejected_rows"]),
           ("Duplicates removed",r["dropped_rows"]),("Warning rows",r["warning_rows"])]
    metrics="".join(f'<div class="metric"><span>{esc(label)}</span><strong>{esc(value)}</strong></div>' for label,value in cards)
    rules="".join(f'<tr><td>{esc(rule["id"])}</td><td>{esc(rule["kind"])}</td><td>{esc(rule["severity"])}</td><td>{rule["failed_rows"]:,}</td><td>{rule["passed_rows"]:,}</td></tr>' for rule in r["rules"])
    transforms="".join(f'<tr><td>{t["step"]}</td><td>{esc(t["operation"])}</td><td>{t["input_rows"]:,}</td><td>{t["output_rows"]:,}</td><td>{t["changed"]:,} {esc(t["changed_unit"])}</td></tr>' for t in r["transforms"])
    denominator=max(1,r["input_rows"])
    bar="".join(f'<div class="{cl}" style="flex:{count/denominator:.6f}" title="{esc(label)}: {count}"></div>' for cl,label,count in
                [("good","Clean",r["clean_rows"]),("bad","Quarantined",r["rejected_rows"]),("neutral","Removed duplicates",r["dropped_rows"])] if count)
    status="PASS" if r["gate_passed"] else "FAIL"
    return f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>DataFlow report — {esc(r["pipeline"])}</title>
<style>
:root{{font:15px/1.5 system-ui,sans-serif;color:#172b37;background:#edf4f5}}*{{box-sizing:border-box}}body{{margin:0}}main{{max-width:1120px;margin:auto;padding:32px 20px 48px}}header{{display:flex;justify-content:space-between;align-items:center;gap:14px;flex-wrap:wrap}}h1{{font-size:32px;letter-spacing:-1px;margin:4px 0}}h2{{font-size:19px;margin:0 0 12px}}p{{color:#506672;margin:8px 0 18px}}.brand{{font-weight:750;color:#197269;letter-spacing:.06em}}.status{{padding:7px 12px;border-radius:7px;font-weight:700;background:#dcefe7;color:#126449}}.status.fail{{background:#fce4db;color:#9d3823}}.grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(145px,1fr));gap:12px;margin:20px 0}}.metric,section{{background:white;border:1px solid #dae4e6;border-radius:12px;padding:18px}}.metric span{{color:#536774;font-size:13px}}.metric strong{{display:block;font-size:28px;margin-top:4px}}section{{margin:14px 0}}.bar{{display:flex;min-height:18px;border-radius:6px;overflow:hidden;background:#dce4e6}}.good{{background:#219684}}.bad{{background:#c65f46}}.neutral{{background:#9baeb5}}.legend{{display:flex;gap:18px;flex-wrap:wrap;font-size:13px;color:#536774;margin-top:12px}}.table{{overflow:auto}}table{{border-collapse:collapse;width:100%;white-space:nowrap}}th,td{{padding:11px;text-align:left;border-bottom:1px solid #e8edef}}th{{background:#f1f5f6;font-size:12px;color:#536774}}footer{{color:#536774;font-size:13px;margin-top:20px}}@media(max-width:600px){{main{{padding:18px 12px}}h1{{font-size:26px}}.metric strong{{font-size:23px}}}}
</style></head><body><main><header><div><div class="brand">DATAFLOW / PIPELINE REPORT</div><h1>{esc(r["pipeline"])}</h1><p>{esc(r["source"])} · Local analysis</p></div><span class="status {'fail' if not r['gate_passed'] else ''}">Quality gate: {status}</span></header>
<div class="grid">{metrics}</div><section><h2>Record disposition</h2><div class="bar" role="img" aria-label="Clean {r['clean_rows']}, quarantined {r['rejected_rows']}, duplicates removed {r['dropped_rows']}">{bar}</div><div class="legend">Clean {r['clean_rows']:,} · Quarantined {r['rejected_rows']:,} · Removed {r['dropped_rows']:,}</div><p>Rejected fraction: {esc(r["rejected_fraction"])} · Maximum: {esc(r["gate"]["max_rejected_fraction"])} · Required clean rows: {r["gate"]["min_clean_rows"]:,}</p></section>
<section><h2>Validation rules</h2><div class="table"><table><thead><tr><th>Rule</th><th>Type</th><th>Severity</th><th>Failed records</th><th>Passed records</th></tr></thead><tbody>{rules}</tbody></table></div></section>
<section><h2>Transform history</h2><div class="table"><table><thead><tr><th>Step</th><th>Operation</th><th>Before</th><th>After</th><th>Changes</th></tr></thead><tbody>{transforms}</tbody></table></div></section>
<footer>Raw CSV outputs are machine-oriented. Spreadsheet applications may interpret formula-like cells. Use this offline summary for safe review. A failed quality gate is not approval to publish cleaned data.</footer></main></body></html>"""

class Store:
    def __init__(self,workspace,*,read_only=False):
        self.root=Path(workspace)
        self.read_only=read_only
        self.runs=self.root/"runs"
        self.db=self.root/"history.sqlite3"
        if read_only:
            if not self.db.is_file() or not self.runs.is_dir():
                raise DataError("Select the original workspace containing verified run artifacts.")
            return
        self.runs.mkdir(parents=True,exist_ok=True)
        conn=self.connect()
        try:
            conn.execute("""CREATE TABLE IF NOT EXISTS runs (
                id TEXT PRIMARY KEY, pipeline TEXT NOT NULL, created_at TEXT NOT NULL,
                source_sha TEXT NOT NULL, config_sha TEXT NOT NULL, manifest_sha TEXT NOT NULL,
                gate_passed INTEGER NOT NULL CHECK(gate_passed IN (0,1)), input_rows INTEGER NOT NULL,
                clean_rows INTEGER NOT NULL, rejected_rows INTEGER NOT NULL, dropped_rows INTEGER NOT NULL
            )""")
            conn.commit()
        finally:
            conn.close()

    def connect(self):
        conn=sqlite3.connect(self.db.resolve().as_uri()+"?mode=ro",uri=True,timeout=10) if self.read_only else sqlite3.connect(self.db,timeout=10)
        conn.row_factory=sqlite3.Row
        return conn

    def get(self,run_id):
        if not RUN_ID.fullmatch(run_id):
            raise DataError("Use a valid run ID from history.")
        conn=self.connect()
        try:
            row=conn.execute("SELECT * FROM runs WHERE id=?",(run_id,)).fetchone()
            if row is None:
                raise DataError("Run ID not found.")
            return dict(row)
        finally:
            conn.close()

    def history(self, name=None, limit=50):
        if not 1<=limit<=500:
            raise DataError("History limit must be 1–500.")
        conn=self.connect()
        try:
            if name:
                return [dict(r) for r in conn.execute("SELECT * FROM runs WHERE pipeline=? ORDER BY created_at DESC,id DESC LIMIT ?",(name,limit))]
            return [dict(r) for r in conn.execute("SELECT * FROM runs ORDER BY created_at DESC,id DESC LIMIT ?",(limit,))]
        finally:
            conn.close()

    def save(self,pipeline:Pipeline,data:Dataset,result:Result,*,on_save=None):
        if self.read_only:raise DataError("Read-only workspace.")
        ident=uuid.uuid4().hex
        created=datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        destination=self.runs/ident
        staging=Path(tempfile.mkdtemp(prefix=".staging-",dir=self.runs))
        published=False
        committed=False
        try:
            write_csv(staging/"clean.csv",["__source_record",*result.columns],result.clean)
            write_csv(staging/"quarantine.csv",["__source_record","__rule_ids","__severity",*result.columns],result.quarantine)
            write_jsonl(staging/"dropped.jsonl",result.dropped)
            write_jsonl(staging/"warnings.jsonl",result.warnings)
            write_json(staging/"report.json",result.report)
            write_json(staging/"pipeline.json",pipeline.model_dump(mode="json"))
            (staging/"report.html").write_text(render_html(result),encoding="utf-8")
            hashes={name:hash_file(staging/name) for name in ARTIFACTS}
            manifest={"format_version":1,"engine_version":__version__,"run_id":ident,"created_at":created,
                "pipeline":pipeline.name,"source_sha256":data.digest,"config_sha256":hashes["pipeline.json"],
                "gate_passed":result.report["gate_passed"],"sha256":hashes}
            write_json(staging/"manifest.json",manifest)
            # All files and hashes exist before the directory is published.
            os.rename(staging,destination)
            published=True
            conn=self.connect()
            try:
                r=result.report
                conn.execute("INSERT INTO runs VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                  (ident,pipeline.name,created,data.digest,hashes["pipeline.json"],hash_file(destination/"manifest.json"),
                   int(r["gate_passed"]),r["input_rows"],r["clean_rows"],r["rejected_rows"],r["dropped_rows"]))
                # Optional scheduler bookkeeping shares the same transaction as the run.
                if on_save is not None:
                    on_save(conn,ident)
                conn.commit()
                committed=True
            finally:
                conn.close()
            return {"run_id":ident,"path":str(destination),"report":result.report,"manifest":manifest}
        finally:
            if not published:
                shutil.rmtree(staging,ignore_errors=True)
            elif not committed:
                shutil.rmtree(destination,ignore_errors=True)

    def verify(self,run_id):
        record=self.get(run_id)
        directory=self.runs/run_id
        if directory.is_symlink() or not directory.is_dir():
            raise DataError("Run artifact directory is missing or unsafe.")
        manifest_path=directory/"manifest.json"
        if manifest_path.is_symlink() or not manifest_path.is_file() or manifest_path.stat().st_size>64_000:
            raise DataError("Manifest is missing or unsafe.")
        if hash_file(manifest_path)!=record["manifest_sha"]:
            raise DataError("Manifest checksum differs from the history entry.")
        try:
            manifest=json.loads(manifest_path.read_text(encoding="utf-8"))
            if manifest["run_id"]!=run_id or set(manifest["sha256"])!=set(ARTIFACTS):
                raise DataError("Manifest does not match this run or artifact set.")
            for name in ARTIFACTS:
                path=directory/name
                if path.is_symlink() or not path.is_file() or hash_file(path)!=manifest["sha256"][name]:
                    raise DataError("Artifact checksum mismatch: "+name)
        except (KeyError,TypeError,json.JSONDecodeError) as exc:
            raise DataError("Invalid manifest.") from exc
        return {"run_id":run_id,"verified":True,"artifacts":len(ARTIFACTS)}

    def compare(self,before,after):
        a=self.get(before)
        b=self.get(after)
        if a["pipeline"]!=b["pipeline"]:
            raise DataError("Compare runs that share a pipeline name.")
        self.verify(before)
        self.verify(after)
        def report(ident):
            return json.loads((self.runs/ident/"report.json").read_text(encoding="utf-8"))
        ra,rb=report(before),report(after)
        rules_a={r["id"]:r for r in ra["rules"]}
        rules_b={r["id"]:r for r in rb["rules"]}
        keys=("input_rows","clean_rows","rejected_rows","dropped_rows","warning_rows")
        return {"pipeline":a["pipeline"],"before":before,"after":after,
            "configuration_changed":a["config_sha"]!=b["config_sha"],
            "source_changed":a["source_sha"]!=b["source_sha"],
            "gate_before":bool(a["gate_passed"]),"gate_after":bool(b["gate_passed"]),
            "delta":{k:rb[k]-ra[k] for k in keys},
            "rule_changes":[{"id":key,"before":rules_a.get(key,{}).get("failed_rows"),
                "after":rules_b.get(key,{}).get("failed_rows"),
                "delta":rules_b[key]["failed_rows"]-rules_a[key]["failed_rows"] if key in rules_a and key in rules_b else None}
                for key in sorted(rules_a.keys()|rules_b.keys())]}
