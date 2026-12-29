"""Command line interface to the DataFlow pipeline engine."""
import argparse
import json
import sqlite3
import sys
from pathlib import Path

from pydantic import ValidationError
from .engine import run
from .source import DataError,load_source
from .store import Store
from .destination import publish,publication_history
from .analytics import catalog,summarize
from .schedule import Scheduler,load_pipeline,timestamp

def parser():
    root=argparse.ArgumentParser(prog="python -m flow",description=__doc__)
    root.add_argument("--workspace",default="workspace",help="Local run directory and history database.")
    sub=root.add_subparsers(dest="command",required=True)
    validate=sub.add_parser("validate",help="Validate pipeline definition without reading data.")
    validate.add_argument("--pipeline",required=True)
    execute=sub.add_parser("run",help="Run a pipeline and write artifacts plus history.")
    execute.add_argument("--pipeline",required=True)
    execute.add_argument("--source",required=True)
    history=sub.add_parser("history",help="List runs in the local history index.")
    history.add_argument("--name")
    history.add_argument("--limit",type=int,default=50)
    verify=sub.add_parser("verify",help="Verify a run's artifact checksums.")
    verify.add_argument("run_id")
    compare=sub.add_parser("compare",help="Compare two verified runs of the same pipeline.")
    compare.add_argument("before")
    compare.add_argument("after")
    destination=sub.add_parser("publish",help="Publish a verified passing run into a dedicated SQLite database.")
    destination.add_argument("run_id")
    destination.add_argument("--destination",required=True)
    destination.add_argument("--target",required=True)
    destination.add_argument("--mode",choices=("append","merge"),default="append")
    destination.add_argument("--key",action="append",default=[],help="Exact business-key column; repeat for a composite key.")
    publications=sub.add_parser("publication-history",help="Inspect destination publication history without changing the database.")
    publications.add_argument("--destination",required=True)
    publications.add_argument("--target",required=True)
    publications.add_argument("--limit",type=int,default=50)
    publications.add_argument("--before",type=int)
    analytics=sub.add_parser("analytics",help="Verify and summarize one published operational snapshot.")
    analytics.add_argument("--destination",required=True)
    analytics.add_argument("--target",help="Managed operational target. Omit to list compatible publications.")
    analytics.add_argument("--run-id",help="Append publication run; omit to select the latest.")
    add=sub.add_parser("schedule-add",help="Register a named local interval schedule.")
    add.add_argument("name")
    add.add_argument("--pipeline",required=True)
    add.add_argument("--source",required=True)
    add.add_argument("--every-minutes",required=True,type=int)
    add.add_argument("--first-due",required=True,help="ISO-8601 timestamp with timezone.")
    add.add_argument("--max-attempts",type=int,default=3)
    add.add_argument("--retry-minutes",type=int,default=5)
    sub.add_parser("schedule-list",help="List schedules and active claims.")
    due=sub.add_parser("run-due",help="Execute currently due local schedules once, then exit.")
    due.add_argument("--limit",type=int,default=20)
    hist=sub.add_parser("schedule-history",help="List attempts for a schedule.")
    hist.add_argument("name")
    hist.add_argument("--limit",type=int,default=50)
    for command in ("schedule-pause","schedule-resume"):
        sub.add_parser(command,help="Change schedule enabled state.").add_argument("name")
    abandon=sub.add_parser("schedule-abandon",help="Recover a running claim after confirming its worker stopped.")
    abandon.add_argument("name")
    abandon.add_argument("due")
    abandon.add_argument("--reason",required=True)
    abandon.add_argument("--worker-stopped",required=True,action="store_true")
    drift=sub.add_parser("schedule-drift",help="Compare a completed slot against its preceding passing baseline.")
    drift.add_argument("name")
    drift.add_argument("due")
    return root

def emit(value):
    print(json.dumps(value,indent=2,ensure_ascii=False))

def main(argv=None):
    args=parser().parse_args(argv)
    try:
        if args.command=="validate":
            pipe=load_pipeline(args.pipeline)
            emit({"valid":True,"pipeline":pipe.name,"rules":len(pipe.rules),"transforms":len(pipe.transforms)})
            return 0
        if args.command=="run":
            pipe=load_pipeline(args.pipeline)
            data=load_source(args.source,pipe.source)
            result=run(data,pipe)
            saved=Store(args.workspace).save(pipe,data,result)
            emit({"run_id":saved["run_id"],"artifact_directory":saved["path"],
                  **{k:result.report[k] for k in ("input_rows","clean_rows","rejected_rows","dropped_rows","warning_rows","gate_passed")},
                  "report_html":str(Path(saved["path"])/"report.html")})
            return 0 if result.report["gate_passed"] else 3
        if args.command=="publication-history":
            emit(publication_history(args.destination,args.target,limit=args.limit,before=args.before))
            return 0
        if args.command=="analytics":
            if not args.target:
                if args.run_id:raise DataError("Select a target when specifying a run.")
                emit(catalog(args.destination))
                return 0
            # Do not create a new workspace while issuing a read-only report.
            emit(summarize(args.destination,Store(args.workspace,read_only=True),args.target,args.run_id))
            return 0
        store=Store(args.workspace)
        if args.command.startswith("schedule-") or args.command=="run-due":
            scheduler=Scheduler(store)
            if args.command=="schedule-add":
                emit(scheduler.add(args.name,args.pipeline,args.source,args.every_minutes,timestamp(args.first_due),args.max_attempts,args.retry_minutes))
            elif args.command=="schedule-list":
                emit(scheduler.list())
            elif args.command=="run-due":
                outcomes=scheduler.run_due(args.limit)
                emit(outcomes)
                if any(x["status"] in ("retry_wait","failed") for x in outcomes):
                    return 1
                if any(x["status"]=="gate_failed" for x in outcomes):
                    return 3
            elif args.command=="schedule-history":
                emit(scheduler.history(args.name,args.limit))
            elif args.command=="schedule-pause" or args.command=="schedule-resume":
                emit(scheduler.set_enabled(args.name,args.command=="schedule-resume"))
            elif args.command=="schedule-abandon":
                emit(scheduler.abandon(args.name,timestamp(args.due),args.reason))
            elif args.command=="schedule-drift":
                emit(scheduler.drift(args.name,timestamp(args.due)))
            return 0
        if args.command=="history":
            emit(store.history(args.name,args.limit))
        elif args.command=="verify":
            emit(store.verify(args.run_id))
        elif args.command=="compare":
            emit(store.compare(args.before,args.after))
        elif args.command=="publish":
            emit(publish(store,args.run_id,args.destination,args.target,mode=args.mode,keys=args.key))
        return 0
    except ValidationError as exc:
        # Print validation location/messages, not arbitrary source cell data.
        errors=[{"loc":e["loc"],"message":e["msg"]} for e in exc.errors(include_input=False,include_url=False)]
        print(json.dumps({"error":"Invalid pipeline","details":errors}),file=sys.stderr)
        return 2
    except (DataError,OSError,sqlite3.Error) as exc:
        print(json.dumps({"error":str(exc)}),file=sys.stderr)
        return 1

if __name__=="__main__":
    raise SystemExit(main())
