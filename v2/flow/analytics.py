"""Read-only, provenance-checked operational analytics for managed publications."""
import csv
import json
import re
import sqlite3
from collections import defaultdict
from contextlib import contextmanager
from datetime import date, datetime, timezone
from pathlib import Path

from .destination import META, SCHEMA, quote, target_name, version
from .engine import typed
from .source import DataError
from .store import RUN_ID

MAX_RECORDS=5000
OPERATIONS=("branch_id","period_start_utc","period_end_utc","record_type","day_utc","payment_method","metric","count","amount_cents")
INCIDENTS=("id","team","category","priority","sla_priority","status","sla_policy_revision","version","created_at","updated_at","response_due","acknowledged_at","resolution_due","resolved_at","closed_at","response_state","response_overdue_seconds","resolution_state","resolution_overdue_seconds","snapshot_utc")
PERIOD_AMOUNTS=("gross_sales","returns","net_sales","expenses","purchase_receipts")
PERIOD_COUNTS=("sale_transactions","return_transactions")
METHODS=("cash","card","transfer")
STATES=("Open","Acknowledged","In progress","Resolved","Closed")
PRIORITIES=("Normal","High","Critical")
CATEGORIES=("Access","Network","Hardware","Software","Security","General")


def require(condition, message):
    if not condition:
        raise DataError(message)


def integer(value, *, signed=False):
    require(isinstance(value,str) and re.fullmatch(r"-?(?:0|[1-9][0-9]{0,18})" if signed else r"0|[1-9][0-9]{0,18}",value)
            and value!="-0" and -(2**63)<=int(value)<=2**63-1,"Invalid integer in operational publication.")
    return int(value)


def iso_day(value):
    require(bool(value.strip()) and typed(value,"date_iso"),"Invalid reporting date.")
    return date.fromisoformat(value)


def iso_time(value):
    require(bool(value.strip()) and typed(value,"datetime_iso"),"Invalid SLA timestamp.")
    return datetime.fromisoformat(value).astimezone(timezone.utc)


@contextmanager
def open_destination(destination):
    path=Path(destination).resolve()
    require(path.is_file(),"Destination database does not exist.")
    conn=sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=10)
    conn.row_factory=sqlite3.Row
    try:
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")
        require(version(conn)==2,"Operational analytics requires a version 2 managed destination.")
        yield conn
    except (sqlite3.Error,json.JSONDecodeError,UnicodeError,csv.Error,OverflowError) as exc:
        raise DataError("Unable to verify operational publication.") from exc
    finally:
        conn.close()


def classify(schema):
    fields=json.loads(schema["columns_json"])
    keys=json.loads(schema["keys_json"])
    require(isinstance(fields,list) and isinstance(keys,list),"Invalid managed schema catalog.")
    columns=tuple(fields)
    if columns==OPERATIONS and schema["mode"]=="append" and keys==[]:
        return "operations",columns
    if columns==INCIDENTS and ((schema["mode"]=="append" and keys==[]) or
                                  (schema["mode"]=="merge" and keys==["id"])):
        return "incidents",columns
    return None,None


def catalog(destination):
    """Bounded selector: latest 20 append runs, latest commit only for merge."""
    path=Path(destination)
    if not path.exists() or path.stat().st_size==0:
        return []
    with open_destination(path) as conn:
        result=[]
        for schema in conn.execute(f"SELECT target,columns_json,mode,keys_json FROM {SCHEMA} ORDER BY target LIMIT 100"):
            kind,_=classify(schema)
            if not kind or not schema["target"].startswith("df_"):continue
            target=schema["target"][3:]
            if target_name(target)!=schema["target"]:continue
            limit=1 if schema["mode"]=="merge" else 20
            runs=[dict(row) for row in conn.execute(f"""SELECT run_id,published_at,records FROM {META}
                  WHERE target=? ORDER BY rowid DESC LIMIT ?""",(schema["target"],limit))]
            if runs:
                result.append({"target":target,"kind":kind,"mode":schema["mode"],"runs":runs})
        return result


def verified_rows(conn, store, table, schema, columns, requested):
    last=conn.execute(f"SELECT * FROM {META} WHERE target=? ORDER BY rowid DESC LIMIT 1",(table,)).fetchone()
    require(last is not None,"Target has no publications.")
    ident=requested if requested is not None else last["run_id"]
    require(isinstance(ident,str) and RUN_ID.fullmatch(ident),"Use a valid publication run ID.")
    if schema["mode"]=="merge":
        require(ident==last["run_id"],"Historical merge snapshots are not retained; select the latest publication.")
    pub=conn.execute(f"SELECT * FROM {META} WHERE target=? AND run_id=?",(table,ident)).fetchone()
    require(pub is not None,"Run is not published to the selected target.")
    require(type(pub["records"]) is int and 1<=pub["records"]<=MAX_RECORDS,"Publication must contain 1–5,000 records.")
    store.verify(ident)
    entry=store.get(ident)
    directory=store.runs/ident
    manifest=json.loads((directory/"manifest.json").read_text(encoding="utf-8"))
    report=json.loads((directory/"report.json").read_text(encoding="utf-8"))
    require(entry["gate_passed"] and report["gate_passed"] and entry["clean_rows"]==pub["records"]
            and report["input_rows"]==report["clean_rows"]==pub["records"]
            and report["rejected_rows"]==report["dropped_rows"]==0,
            "Analytics requires a passing publication with no lost or quarantined records.")
    require(pub["source_sha"]==entry["source_sha"] and pub["config_sha"]==entry["config_sha"]
            and pub["clean_sha"]==manifest["sha256"]["clean.csv"],
            "Publication metadata differs from verified run artifacts.")
    fields=["__run_id","__source_record",*columns]
    select=f"SELECT {','.join(map(quote,fields))} FROM {quote(table)}"
    args=()
    if schema["mode"]=="append":
        select+=" WHERE __run_id=?"
        args=(ident,)
    # In merge mode the ENTIRE target must equal the latest complete source
    # snapshot. Older retained IDs or partial/out-of-scope updates block KPIs.
    rows=conn.execute(select+" ORDER BY __source_record LIMIT ?",(*args,MAX_RECORDS+1))
    data=[]
    with (directory/"clean.csv").open(encoding="utf-8",newline="") as handle:
        reader=csv.reader(handle,strict=True)
        require(next(reader,None)==["__source_record",*columns],"Clean artifact schema differs from target.")
        for row in rows:
            source=next(reader,None)
            require(source is not None and len(source)==len(columns)+1 and row["__run_id"]==ident
                    and str(row["__source_record"])==source[0] and tuple(row)[2:]==tuple(source[1:]),
                    "Current published rows differ from the verified snapshot (mixed lineage or modified data).")
            data.append(dict(zip(columns,source[1:])))
        require(next(reader,None) is None and len(data)==pub["records"],"Published snapshot is incomplete.")
    return data,{"target":table[3:],"mode":schema["mode"],"run_id":ident,
                 "published_at":pub["published_at"],"records":len(data),"clean_sha256":pub["clean_sha"]}


def operations_summary(rows):
    scope={(integer(r["branch_id"]),iso_day(r["period_start_utc"]),iso_day(r["period_end_utc"])) for r in rows}
    require(len(scope)==1,"Operations snapshot must contain exactly one branch and reporting period.")
    branch,start,end=next(iter(scope))
    require(branch>0 and 0<=(end-start).days<=366,"Invalid branch or reporting period.")
    period={};daily=defaultdict(dict);methods=defaultdict(dict)
    for r in rows:
        kind,metric,day,method=r["record_type"],r["metric"],r["day_utc"],r["payment_method"]
        amount,count=r["amount_cents"],r["count"]
        if kind=="period":
            require(not day and not method and metric in (*PERIOD_AMOUNTS,*PERIOD_COUNTS) and metric not in period,
                    "Invalid or duplicate period metric.")
            if metric in PERIOD_AMOUNTS:
                require(not count,"Period amount must not include a count.")
                period[metric]=integer(amount,signed=metric=="net_sales")
            else:
                require(not amount,"Period count must not include an amount.")
                period[metric]=integer(count)
        elif kind=="day":
            require(day and not method and start<=iso_day(day)<=end and metric in ("gross_sales","returns","net_sales")
                    and metric not in daily[day],"Invalid or duplicate daily metric.")
            require(metric!="net_sales" or not count,"Daily net sales must not include a count.")
            daily[day][metric]=(integer(amount,signed=metric=="net_sales"),integer(count) if metric!="net_sales" else 0)
        elif kind=="payment_method":
            require(not day and method in METHODS and metric in ("gross_sales","returns") and metric not in methods[method],
                    "Invalid or duplicate payment-method metric.")
            methods[method][metric]=(integer(amount),integer(count))
        else:
            raise DataError("Unknown operations record type.")
    require(set(period)==set((*PERIOD_AMOUNTS,*PERIOD_COUNTS)),"Required period metrics are missing.")
    require(period["gross_sales"]-period["returns"]==period["net_sales"],"Period gross, returns and net sales do not reconcile.")
    for d in daily.values():
        require(set(d)=={"gross_sales","returns","net_sales"} and d["gross_sales"][0]-d["returns"][0]==d["net_sales"][0],
                "Daily metrics are incomplete or do not reconcile.")
    for grouped in (daily,methods):
        for metric,counter in (("gross_sales","sale_transactions"),("returns","return_transactions")):
            require(sum(d.get(metric,(0,0))[0] for d in grouped.values())==period[metric]
                    and sum(d.get(metric,(0,0))[1] for d in grouped.values())==period[counter],
                    "Detailed amounts or transaction counts do not reconcile with period totals.")
    # Monetary values and operational counts are strings so JSON clients do not
    # lose integer precision when they exceed JavaScript's safe integer range.
    metrics={key:str(value) for key,value in period.items()}
    days=[{"day":d,**{k:str(v[0]) for k,v in values.items()},
           "sale_transactions":str(values["gross_sales"][1]),"return_transactions":str(values["returns"][1])}
          for d,values in sorted(daily.items())]
    payments=[{"method":m,"gross_sales":str(values.get("gross_sales",(0,0))[0]),
               "returns":str(values.get("returns",(0,0))[0]),
               "net_sales":str(values.get("gross_sales",(0,0))[0]-values.get("returns",(0,0))[0]),
               "sale_transactions":str(values.get("gross_sales",(0,0))[1]),
               "return_transactions":str(values.get("returns",(0,0))[1])} for m,values in sorted(methods.items())]
    return {"branch_id":str(branch),"period_start_utc":start.isoformat(),"period_end_utc":end.isoformat(),
            "metrics":metrics,"daily":days,"payments":payments}


def incident_summary(rows):
    snapshots={iso_time(r["snapshot_utc"]) for r in rows}
    require(len(snapshots)==1,"Incidents must share one SLA snapshot time.")
    snapshot=next(iter(snapshots))
    ids=set();teams=defaultdict(lambda:{"total":0,"active":0,"response_breached":0,"resolution_breached":0})
    totals={"total":0,"active":0,"response_breached":0,"resolution_breached":0,"active_critical":0}
    statuses={s:0 for s in STATES}
    for row in rows:
        ident=integer(row["id"])
        require(ident>0 and ident not in ids,"Duplicate or invalid incident ID.")
        ids.add(ident)
        require(row["status"] in STATES and row["category"] in CATEGORIES
                and row["priority"] in PRIORITIES and row["sla_priority"] in PRIORITIES
                and 0<len(row["team"])<=64 and integer(row["version"])>0,
                "Invalid incident metadata.")
        integer(row["sla_policy_revision"])
        created,updated=iso_time(row["created_at"]),iso_time(row["updated_at"])
        require(created<=updated<=snapshot,"Incident creation or update time is outside the snapshot.")
        if row["closed_at"]:
            require(created<=iso_time(row["closed_at"])<=snapshot,"Invalid incident close time.")
        active=row["status"] not in ("Resolved","Closed")
        patch={"total":1,"active":int(active)}
        for name,done in (("response","acknowledged_at"),("resolution","resolved_at")):
            due=iso_time(row[name+"_due"])
            actual=iso_time(row[done]) if row[done] else None
            require(due>=created and (actual is None or created<=actual<=snapshot),"Invalid SLA timeline.")
            end=actual or snapshot
            expected="breached" if end>due else ("met" if actual else "pending")
            seconds=max(0,int((end-due).total_seconds()))
            require(row[name+"_state"]==expected and integer(row[name+"_overdue_seconds"])==seconds,
                    "Exported SLA state or overdue duration does not match timestamps.")
            patch[name+"_breached"]=int(expected=="breached")
        for k,v in patch.items():
            totals[k]+=v;teams[row["team"]][k]+=v
        totals["active_critical"]+=int(active and row["priority"]=="Critical")
        statuses[row["status"]]+=1
    return {"snapshot_utc":snapshot.isoformat(),"metrics":totals,"statuses":statuses,
            "teams":[{"team":name,**values} for name,values in sorted(teams.items())]}


def summarize(destination,store,target,run_id=None):
    table=target_name(target)
    with open_destination(destination) as conn:
        schema=conn.execute(f"SELECT columns_json,mode,keys_json FROM {SCHEMA} WHERE target=?",(table,)).fetchone()
        require(schema is not None,"Managed target does not exist.")
        kind,columns=classify(schema)
        require(kind is not None,"Target is not a supported operational publication schema and mode.")
        rows,provenance=verified_rows(conn,store,table,schema,columns,run_id)
        return {"kind":kind,"provenance":provenance,
                **(operations_summary(rows) if kind=="operations" else incident_summary(rows))}
