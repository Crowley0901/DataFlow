"""Explicit, quality-gated append or keyed merge into a dedicated SQLite database."""
import csv
from datetime import datetime, timezone
import json
import re
import sqlite3
from pathlib import Path

from .source import DataError
from .store import Store

TARGET=re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,47}$")
LEGACY_MARKER="dataflow_destination_v1"
MARKER="dataflow_destination_v2"
META="__dataflow_publications"
SCHEMA="__dataflow_tables"

def quote(value):return '"'+value.replace('"','""')+'"'
def target_name(target):
    if not isinstance(target,str) or not TARGET.fullmatch(target) or target.lower().startswith("sqlite_"):
        raise DataError("Target must use 1–48 letters, numbers or underscores, beginning with a letter.")
    return "df_"+target.lower()

def encode(values):
    return json.dumps(values,ensure_ascii=False,separators=(",",":"))

def validate_policy(mode, keys):
    if mode not in ("append","merge"):
        raise DataError("Choose append or merge.")
    if not isinstance(keys,(list,tuple)) or any(not isinstance(k,str) or not k for k in keys):
        raise DataError("Merge keys must be exact output column names.")
    keys=list(keys)
    if mode=="append" and keys:
        raise DataError("Business keys are only supported in merge mode.")
    if mode=="merge" and (not 1<=len(keys)<=8 or len(set(keys))!=len(keys)):
        raise DataError("Merge requires 1–8 distinct business-key columns.")
    return keys

def objects(conn):
    return {x[0] for x in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}

def version(conn):
    tables=objects(conn)
    if MARKER in tables and LEGACY_MARKER not in tables and [tuple(r) for r in conn.execute(f"SELECT version FROM {MARKER}")]==[(2,)]:
        return 2
    if LEGACY_MARKER in tables and MARKER not in tables and [tuple(r) for r in conn.execute(f"SELECT version FROM {LEGACY_MARKER}")]==[(1,)]:
        return 1
    return None

def initialize(conn, existing):
    tables=objects(conn)
    current=version(conn)
    if current is None:
        if existing or conn.execute('SELECT 1 FROM sqlite_master LIMIT 1').fetchone():
            raise DataError("Existing database is not a dedicated DataFlow destination.")
        conn.execute(f"CREATE TABLE {MARKER}(version INTEGER PRIMARY KEY CHECK(version=2))")
        conn.execute(f"INSERT INTO {MARKER} VALUES(2)")
        conn.execute(f"""CREATE TABLE {SCHEMA}(target TEXT PRIMARY KEY,columns_json TEXT NOT NULL,
            mode TEXT NOT NULL CHECK(mode IN ('append','merge')),keys_json TEXT NOT NULL)""")
        conn.execute(f"""CREATE TABLE {META}(
            target TEXT NOT NULL REFERENCES {SCHEMA}(target),source_sha TEXT NOT NULL,config_sha TEXT NOT NULL,
            run_id TEXT NOT NULL,records INTEGER NOT NULL,clean_sha TEXT NOT NULL,
            inserted INTEGER NOT NULL,updated INTEGER NOT NULL,published_at TEXT,
            PRIMARY KEY(target,source_sha,config_sha),UNIQUE(target,run_id))""")
    elif current==1:
        # Existing v1 targets were append-only. Upgrade without rewriting their
        # tables and remove the old marker so pre-upgrade clients refuse v2 DBs.
        conn.execute(f"ALTER TABLE {SCHEMA} ADD COLUMN mode TEXT NOT NULL DEFAULT 'append' CHECK(mode IN ('append','merge'))")
        conn.execute(f"ALTER TABLE {SCHEMA} ADD COLUMN keys_json TEXT NOT NULL DEFAULT '[]'")
        conn.execute(f"ALTER TABLE {META} ADD COLUMN inserted INTEGER NOT NULL DEFAULT 0")
        conn.execute(f"ALTER TABLE {META} ADD COLUMN updated INTEGER NOT NULL DEFAULT 0")
        conn.execute(f"ALTER TABLE {META} ADD COLUMN published_at TEXT")
        conn.execute(f"UPDATE {META} SET inserted=records")
        conn.execute(f"CREATE TABLE {MARKER}(version INTEGER PRIMARY KEY CHECK(version=2))")
        conn.execute(f"INSERT INTO {MARKER} VALUES(2)")
        conn.execute(f"DROP TABLE {LEGACY_MARKER}")

def publish(store:Store,run_id,destination,target,*,mode="append",keys=(),allow_empty=False):
    target=target_name(target)
    keys=validate_policy(mode,keys)
    store.verify(run_id)
    entry=store.get(run_id)
    directory=store.runs/run_id
    clean_sha=json.loads((directory/"manifest.json").read_text())["sha256"]["clean.csv"]
    if not entry["gate_passed"]:
        raise DataError("Cannot publish a run whose quality gate failed.")
    dest=Path(destination).resolve()
    if (dest==store.db.resolve() or dest.is_relative_to(store.runs.resolve())
        or dest.exists() and dest.samefile(store.db)):
        raise DataError("Destination must be outside the run artifact directory and history database.")
    config=json.loads((directory/"pipeline.json").read_text())
    report=json.loads((directory/"report.json").read_text())
    if config["source"]["kind"]=="sqlite" and report["source"].rsplit(":",1)[0]==dest.name:
        raise DataError("Destination filename matches the SQLite source; use a separate dedicated database.")
    if not dest.parent.is_dir():raise DataError("Destination parent directory must exist.")
    existing=dest.exists() and not (allow_empty and dest.stat().st_size==0)
    conn=sqlite3.connect(dest,timeout=10)
    try:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("BEGIN IMMEDIATE")
        initialize(conn,existing)
        with (directory/"clean.csv").open(encoding="utf-8",newline="") as handle:
            reader=csv.reader(handle,strict=True)
            fields=next(reader,None)
            if not fields or fields[0]!="__source_record":raise DataError("Unexpected clean artifact schema.")
            columns=fields[1:]
            if len({c.casefold() for c in columns})!=len(columns) or any(c.casefold() in ("__run_id","__source_record") for c in columns):
                raise DataError("Destination column names conflict case-insensitively.")
            if any(k not in columns for k in keys):
                raise DataError("Every business key must exist in the clean output schema.")
            fingerprint=encode(columns)
            policy=encode(keys)
            schema=conn.execute(f"SELECT columns_json,mode,keys_json FROM {SCHEMA} WHERE target=?",(target,)).fetchone()
            if schema and schema[0]!=fingerprint:
                raise DataError("Target schema differs. Choose a new target for schema changes.")
            if schema and schema[1:]!=(mode,policy):
                raise DataError("Target publication mode or business keys differ. Choose a new target.")
            if not schema:
                if target in objects(conn):raise DataError("Target exists outside the managed table catalog.")
                definitions=",".join(quote(c)+" TEXT NOT NULL" for c in columns)
                constraint="PRIMARY KEY(__run_id,__source_record)" if mode=="append" else (
                    "PRIMARY KEY("+",".join(map(quote,keys))+"),UNIQUE(__run_id,__source_record)")
                conn.execute(f"CREATE TABLE {quote(target)}(__run_id TEXT NOT NULL,__source_record INTEGER NOT NULL,{definitions},{constraint})")
                conn.execute(f"INSERT INTO {SCHEMA}(target,columns_json,mode,keys_json) VALUES(?,?,?,?)",(target,fingerprint,mode,policy))
            previous=conn.execute(f"""SELECT run_id,records,clean_sha,inserted,updated FROM {META}
                WHERE target=? AND source_sha=? AND config_sha=?""",(target,entry["source_sha"],entry["config_sha"])).fetchone()
            if previous:
                if previous[2]!=clean_sha:raise DataError("Source/config already published with different clean output; use a new target.")
                conn.commit()
                return {"target":target,"run_id":previous[0],"records":previous[1],"inserted":previous[3],"updated":previous[4],
                        "mode":mode,"keys":keys,"replayed":True}
            count=inserted=updated=0
            # Explicit columns ensure lineage is always written to the intended fields.
            names=["__run_id","__source_record",*columns]
            insert=f"INSERT INTO {quote(target)}("+",".join(map(quote,names))+") VALUES("+",".join("?" for _ in names)+")"
            if mode=="merge":
                positions=[columns.index(k)+1 for k in keys]
                where=" AND ".join(quote(k)+"=?" for k in keys)
                key_select=f"SELECT 1 FROM {quote(target)} WHERE {where}"
                assignments=",".join(quote(c)+"=excluded."+quote(c) for c in names if c not in keys)
                insert+=" ON CONFLICT("+",".join(map(quote,keys))+") DO UPDATE SET "+assignments
                seen=set()
            for row in reader:
                if len(row)!=len(fields) or not row[0].isascii() or not row[0].isdigit() or int(row[0])<1:
                    raise DataError("Clean artifact contains invalid row lineage.")
                if mode=="merge":
                    key=tuple(row[i] for i in positions)
                    if any(not k.strip() for k in key):
                        raise DataError(f"Blank business key at source record {row[0]}.")
                    if key in seen:
                        raise DataError(f"Duplicate business key at source record {row[0]}.")
                    seen.add(key)
                    if conn.execute(key_select,key).fetchone():updated+=1
                    else:inserted+=1
                else:inserted+=1
                conn.execute(insert,(run_id,int(row[0]),*row[1:]))
                count+=1
            if count!=entry["clean_rows"]:raise DataError("Clean artifact count differs from history.")
            conn.execute(f"""INSERT INTO {META}
                (target,source_sha,config_sha,run_id,records,clean_sha,inserted,updated,published_at)
                VALUES(?,?,?,?,?,?,?,?,?)""",
                (target,entry["source_sha"],entry["config_sha"],run_id,count,clean_sha,inserted,updated,datetime.now(timezone.utc).isoformat()))
        conn.commit()
        return {"target":target,"run_id":run_id,"records":count,"inserted":inserted,"updated":updated,
                "mode":mode,"keys":keys,"replayed":False}
    except (csv.Error,sqlite3.Error,OverflowError) as exc:
        conn.rollback()
        raise DataError("Destination transaction failed; no publication was committed.") from exc
    except Exception:
        conn.rollback();raise
    finally:conn.close()

def publication_history(destination,target,*,limit=50,before=None):
    """Read only audit metadata; never initialize or mutate a destination."""
    target=target_name(target)
    if type(limit) is not int or not 1<=limit<=100 or (before is not None and (type(before) is not int or not 1<=before<=2**63-1)):
        raise DataError("Invalid history page.")
    path=Path(destination).resolve()
    if not path.is_file():raise DataError("Destination database does not exist.")
    conn=sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=10)
    conn.row_factory=sqlite3.Row
    try:
        conn.execute("BEGIN")
        v=version(conn)
        if v not in (1,2):raise DataError("Not a dedicated DataFlow destination.")
        cols="columns_json,mode,keys_json" if v==2 else "columns_json,'append' AS mode,'[]' AS keys_json"
        schema=conn.execute(f"SELECT {cols} FROM {SCHEMA} WHERE target=?",(target,)).fetchone()
        if not schema:raise DataError("Managed target does not exist.")
        counters="inserted,updated,published_at" if v==2 else "records AS inserted,0 AS updated,NULL AS published_at"
        q=f"SELECT rowid AS id,run_id,source_sha,config_sha,clean_sha,records,{counters} FROM {META} WHERE target=?"
        args=[target]
        if before is not None:q+=" AND rowid<?";args.append(before)
        items=[dict(row) for row in conn.execute(q+" ORDER BY rowid DESC LIMIT ?",(*args,limit+1))]
        total=conn.execute(f"SELECT COUNT(*) FROM {quote(target)}").fetchone()[0]
        return {"target":target,"mode":schema["mode"],"keys":json.loads(schema["keys_json"]),
                "columns":json.loads(schema["columns_json"]),"current_rows":total,"items":items[:limit],
                "next_before":items[limit-1]["id"] if len(items)>limit else None}
    except sqlite3.Error as exc:
        raise DataError("Unable to read destination publication history.") from exc
    finally:conn.close()

def publication_targets(destination):
    """Return the first 100 managed targets; no file is created."""
    path=Path(destination).resolve()
    if not path.exists() or path.stat().st_size==0:return []
    conn=sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=10)
    try:
        conn.execute("BEGIN")
        v=version(conn)
        if v not in (1,2):raise DataError("Not a dedicated DataFlow destination.")
        policy="mode,keys_json" if v==2 else "'append','[]'"
        return [{"target":row[0][3:],"mode":row[1],"keys":json.loads(row[2])}
                for row in conn.execute(f"SELECT target,{policy} FROM {SCHEMA} ORDER BY target LIMIT 100")]
    except sqlite3.Error as exc:
        raise DataError("Unable to read destination targets.") from exc
    finally:conn.close()
