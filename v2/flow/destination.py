"""Explicit, quality-gated publication into a dedicated local SQLite destination."""
import csv
import json
import re
import sqlite3
from pathlib import Path

from .source import DataError
from .store import Store

TARGET=re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,47}$")
MARKER="dataflow_destination_v1"
META="__dataflow_publications"
SCHEMA="__dataflow_tables"
def quote(value):return '"'+value.replace('"','""')+'"'

def publish(store:Store,run_id,destination,target):
    if not TARGET.fullmatch(target) or target.lower().startswith("sqlite_"):
        raise DataError("Target must use 1–48 letters, numbers or underscores, beginning with a letter.")
    target="df_"+target.lower()
    store.verify(run_id)
    entry=store.get(run_id)
    clean_sha=json.loads((store.runs/run_id/"manifest.json").read_text())["sha256"]["clean.csv"]
    if not entry["gate_passed"]:
        raise DataError("Cannot publish a run whose quality gate failed.")
    directory=store.runs/run_id
    dest=Path(destination).resolve()
    if dest==store.db.resolve() or dest.is_relative_to(store.runs.resolve()):
        raise DataError("Destination must be outside the run artifact directory and history database.")
    config=json.loads((directory/"pipeline.json").read_text())
    report=json.loads((directory/"report.json").read_text())
    if config["source"]["kind"]=="sqlite" and report["source"].rsplit(":",1)[0]==dest.name:
        raise DataError("Destination filename matches the SQLite source; use a separate dedicated database.")
    if not dest.parent.is_dir():raise DataError("Destination parent directory must exist.")
    existing=dest.exists()
    # Existing arbitrary databases are rejected; only the engine's dedicated DB is accepted.
    conn=sqlite3.connect(dest,timeout=10)
    try:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("BEGIN IMMEDIATE")
        objects={x[0] for x in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if existing and MARKER not in objects:
            raise DataError("Existing database is not a dedicated DataFlow destination.")
        if not existing and objects and MARKER not in objects:
            raise DataError("Destination database already contains unrelated tables.")
        conn.execute(f"CREATE TABLE IF NOT EXISTS {MARKER}(version INTEGER PRIMARY KEY CHECK(version=1))")
        conn.execute(f"INSERT OR IGNORE INTO {MARKER} VALUES(1)")
        conn.execute(f"CREATE TABLE IF NOT EXISTS {SCHEMA}(target TEXT PRIMARY KEY,columns_json TEXT NOT NULL)")
        conn.execute(f"""CREATE TABLE IF NOT EXISTS {META}(
            target TEXT NOT NULL REFERENCES {SCHEMA}(target),source_sha TEXT NOT NULL,config_sha TEXT NOT NULL,
            run_id TEXT NOT NULL,records INTEGER NOT NULL,clean_sha TEXT NOT NULL,PRIMARY KEY(target,source_sha,config_sha),
            UNIQUE(target,run_id))""")
        with (directory/"clean.csv").open(encoding="utf-8",newline="") as handle:
            reader=csv.reader(handle,strict=True)
            fields=next(reader,None)
            if not fields or fields[0]!="__source_record":raise DataError("Unexpected clean artifact schema.")
            columns=fields[1:]
            if len({c.casefold() for c in columns})!=len(columns) or any(c.casefold() in ("__run_id","__source_record") for c in columns):
                raise DataError("Destination column names conflict case-insensitively.")
            fingerprint=json.dumps(columns,ensure_ascii=False,separators=(",",":"))
            schema=conn.execute(f"SELECT columns_json FROM {SCHEMA} WHERE target=?",(target,)).fetchone()
            if schema and schema[0]!=fingerprint:
                raise DataError("Target schema differs. Choose a new target for schema changes.")
            if not schema:
                if target in objects:raise DataError("Target exists outside the managed table catalog.")
                definitions=",".join(quote(c)+" TEXT NOT NULL" for c in columns)
                conn.execute(f"CREATE TABLE {quote(target)}(__run_id TEXT NOT NULL,__source_record INTEGER NOT NULL,{definitions},PRIMARY KEY(__run_id,__source_record))")
                conn.execute(f"INSERT INTO {SCHEMA} VALUES(?,?)",(target,fingerprint))
            previous=conn.execute(f"SELECT run_id,records,clean_sha FROM {META} WHERE target=? AND source_sha=? AND config_sha=?",(target,entry["source_sha"],entry["config_sha"])).fetchone()
            if previous:
                if previous[2]!=clean_sha:raise DataError("Source/config already published with different clean output; use a new target.")
                conn.commit()
                return {"target":target,"run_id":previous[0],"records":previous[1],"replayed":True}
            count=0
            insert=f"INSERT INTO {quote(target)} VALUES("+",".join("?" for _ in range(len(fields)+1))+")"
            for row in reader:
                if len(row)!=len(fields) or not row[0].isdigit() or int(row[0])<1:
                    raise DataError("Clean artifact contains invalid row lineage.")
                conn.execute(insert,(run_id,int(row[0]),*row[1:]))
                count+=1
            if count!=entry["clean_rows"]:raise DataError("Clean artifact count differs from history.")
            conn.execute(f"INSERT INTO {META} VALUES(?,?,?,?,?,?)",(target,entry["source_sha"],entry["config_sha"],run_id,count,clean_sha))
        conn.commit()
        return {"target":target,"run_id":run_id,"records":count,"replayed":False}
    except (csv.Error,sqlite3.Error) as exc:
        conn.rollback()
        raise DataError("Destination transaction failed; no publication was committed.") from exc
    except Exception:
        conn.rollback();raise
    finally:conn.close()
