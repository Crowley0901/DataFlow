"""Command line interface to the DataFlow pipeline engine."""
import argparse
import json
import sqlite3
import sys
from pathlib import Path

from pydantic import ValidationError
from .config import Pipeline
from .engine import run
from .source import DataError,load_source
from .store import Store
from .destination import publish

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
    return root

def load_pipeline(path):
    p=Path(path)
    if p.stat().st_size>256*1024:
        raise DataError("Pipeline configuration exceeds 256 KiB.")
    return Pipeline.model_validate_json(p.read_text(encoding="utf-8"))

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
        store=Store(args.workspace)
        if args.command=="history":
            emit(store.history(args.name,args.limit))
        elif args.command=="verify":
            emit(store.verify(args.run_id))
        elif args.command=="compare":
            emit(store.compare(args.before,args.after))
        elif args.command=="publish":
            emit(publish(store,args.run_id,args.destination,args.target))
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
