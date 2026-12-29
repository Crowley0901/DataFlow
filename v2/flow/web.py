"""Local-only browser workbench. Not a public upload or multi-user service."""
import csv
import json
import os
import sqlite3
from pathlib import Path
from typing import Annotated, Literal

from fastapi import FastAPI, Request, HTTPException, Query
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from starlette.middleware.trustedhost import TrustedHostMiddleware

from . import __version__
from .config import Pipeline
from .engine import run
from .destination import publish, publication_history, publication_targets
from .analytics import catalog as analytics_catalog, summarize
from .schedule import Scheduler, managed_source, SOURCE_EXTENSIONS, timestamp
from .source import load_source, DataError
from .store import Store

HERE = Path(__file__).resolve().parent
EXAMPLES = HERE.parent / "examples"
MAX_BODY = 300 * 1024
PRESETS = (
    ("Sales data quality", "sales_pipeline.json", "sales_dirty.csv"),
    ("Enterprise Manager operations", "enterprise_operations_pipeline.json", "enterprise_operations.csv"),
    ("SmartDesk SLA snapshot", "smartdesk_sla_pipeline.json", "smartdesk_sla.csv"),
)

class RunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    definition: str = Field(min_length=2, max_length=256*1024)
    source: str = Field(min_length=1,max_length=255)

class ScheduleRequest(RunRequest):
    name: str = Field(pattern=r"^[a-z][a-z0-9_-]{0,63}$")
    first_due: str = Field(min_length=20, max_length=35)
    interval_minutes: int = Field(strict=True, ge=1, le=525600)
    retry_minutes: int = Field(default=5, strict=True, ge=1, le=1440)
    max_attempts: int = Field(default=3, strict=True, ge=1, le=5)

class ScheduleState(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool = Field(strict=True)

class DueRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    limit: int = Field(default=5, strict=True, ge=1, le=10)

class Definition(BaseModel):
    model_config = ConfigDict(extra="forbid")
    definition: str = Field(min_length=2,max_length=256*1024)

class PublicationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    target: str = Field(pattern=r"^[A-Za-z][A-Za-z0-9_]{0,47}$")
    mode: Literal["append","merge"] = "append"
    keys: list[Annotated[str,Field(min_length=1,max_length=128)]] = Field(default_factory=list,max_length=8)

def contract(definition):
    if len(definition.encode("utf-8")) > 256*1024:
        raise DataError("Pipeline definition exceeds 256 KiB.")
    try:
        return Pipeline.model_validate_json(definition)
    except ValidationError as exc:
        raise HTTPException(422, detail=[
            {"field":".".join(map(str,e["loc"])), "message":e["msg"]}
            for e in exc.errors(include_input=False,include_url=False)
        ]) from exc

def create_app(workspace=None, input_root=None, *, testing=False):
    root=Path(input_root or os.environ.get("DF_INPUT_ROOT", EXAMPLES)).resolve(strict=True)
    if not root.is_dir():
        raise RuntimeError("DF_INPUT_ROOT must point to a directory.")
    store=Store(workspace or os.environ.get("DF_WORKSPACE","workspace"))
    scheduler=Scheduler(store)
    app=FastAPI(title="DataFlow Local Workbench",version=__version__,docs_url=None,redoc_url=None,openapi_url=None)
    app.add_middleware(TrustedHostMiddleware,allowed_hosts=["localhost","127.0.0.1"] + (["testserver"] if testing else []))

    @app.middleware("http")
    async def guard(request:Request,call_next):
        if request.method not in {"GET","HEAD"}:
            if request.headers.get("X-DataFlow-Local")!="1":
                return JSONResponse({"detail":"Local workbench request required."},status_code=403)
            if request.headers.get("origin") not in (None,f"{request.url.scheme}://{request.headers.get('host')}"):
                return JSONResponse({"detail":"Cross-origin request denied."},status_code=403)
            try:
                length=int(request.headers.get("content-length","-1"))
            except ValueError:
                length=-1
            if not 0<=length<=MAX_BODY:
                return JSONResponse({"detail":"Request exceeds size limit or has no length."},status_code=413)
        response=await call_next(request)
        response.headers["Cache-Control"]="no-store"
        response.headers["X-Content-Type-Options"]="nosniff"
        response.headers["X-Frame-Options"]="DENY"
        response.headers["Referrer-Policy"]="no-referrer"
        response.headers["Content-Security-Policy"]="default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"
        return response

    @app.exception_handler(RequestValidationError)
    async def validation(_,exc):
        return JSONResponse({"detail":[{"field":".".join(map(str,e["loc"])),"message":e["msg"]} for e in exc.errors()]},status_code=422)

    @app.exception_handler(DataError)
    async def data_error(_,exc):
        return JSONResponse({"detail":str(exc)},status_code=400)

    @app.exception_handler(OSError)
    @app.exception_handler(sqlite3.Error)
    async def storage_error(_,exc):
        return JSONResponse({"detail":"Local storage operation failed. Check file access and workspace."},status_code=409)

    def source_path(name,kind):
        return managed_source(root,name,kind)

    @app.get("/")
    def index():
        return FileResponse(HERE/"static"/"index.html")

    @app.get("/api/setup")
    def setup():
        extensions=set().union(*SOURCE_EXTENSIONS.values())
        sources=sorted(p.name for p in root.iterdir() if p.suffix.lower() in extensions and not p.is_symlink() and p.is_file())
        presets=[{"label":label,"definition":(EXAMPLES/config).read_text(encoding="utf-8"),
                  "source":source} for label,config,source in PRESETS]
        return {"version":__version__,"sources":sources[:500],"sample":presets[0]["definition"],"presets":presets}

    @app.post("/api/validate")
    def validate(body:Definition):
        pipe=contract(body.definition)
        return {"name":pipe.name,"kind":pipe.source.kind,"rules":len(pipe.rules),"transforms":len(pipe.transforms)}

    @app.post("/api/normalize")
    def normalize(body:Definition):
        # Preserve decimal contract values as strings, not browser binary floats.
        pipe=contract(body.definition)
        normalized=pipe.model_dump_json(indent=2,exclude_none=True)
        if len(normalized.encode("utf-8"))>256*1024:
            normalized=pipe.model_dump_json(exclude_none=True)
        if len(normalized.encode("utf-8"))>256*1024:
            raise DataError("Normalized contract exceeds 256 KiB.")
        return {"definition":normalized}

    @app.post("/api/run", status_code=201)
    def execute(body:RunRequest):
        pipe=contract(body.definition)
        data=load_source(source_path(body.source,pipe.source.kind),pipe.source)
        result=run(data,pipe)
        saved=store.save(pipe,data,result)
        return {"run_id":saved["run_id"],"report":result.report}

    @app.get("/api/history")
    def history():
        return store.history(limit=100)

    @app.get("/api/runs/{run_id}")
    def report(run_id:str):
        integrity=store.verify(run_id)
        return {"run_id":run_id,"integrity":integrity,"report":json.loads((store.runs/run_id/"report.json").read_text(encoding="utf-8"))}

    @app.get("/api/compare")
    def compare(before:str,after:str):
        return store.compare(before,after)

    def destination():
        path=store.root.resolve()/"managed-publications.sqlite3"
        if path.is_symlink() or (path.exists() and (not path.is_file() or path.stat().st_nlink!=1)):
            raise DataError("Managed destination must be a regular, unlinked workspace file.")
        return path

    @app.get("/api/publication-schema/{run_id}")
    def publication_schema(run_id:str):
        store.verify(run_id)
        with (store.runs/run_id/"clean.csv").open(encoding="utf-8",newline="") as f:
            fields=next(csv.reader(f),None)
        if not fields or fields[0]!="__source_record":raise DataError("Unexpected clean artifact schema.")
        return {"run_id":run_id,"columns":fields[1:],"gate_passed":bool(store.get(run_id)["gate_passed"])}

    @app.get("/api/publications")
    def targets():
        return publication_targets(destination())

    @app.get("/api/publications/{target}")
    def publications(target:str,limit:int=Query(50,ge=1,le=100),before:int|None=Query(None,ge=1,le=2**63-1)):
        return publication_history(destination(),target,limit=limit,before=before)

    @app.post("/api/publications",status_code=201)
    def publish_run(body:PublicationRequest):
        return publish(store,body.run_id,destination(),body.target,mode=body.mode,keys=body.keys,allow_empty=True)

    @app.get("/api/analytics")
    def analytics_targets():
        return analytics_catalog(destination())

    @app.get("/api/analytics/{target}")
    def analytics_summary(target:str,run_id:str|None=Query(None,pattern=r"^[a-f0-9]{32}$")):
        return summarize(destination(),Store(store.root,read_only=True),target,run_id)

    @app.get("/api/schedules")
    def schedules():
        # Expose only operational status, never absolute local source paths.
        keys=("name","enabled","next_due","active_status","retry_at","interval_seconds","managed")
        return [{k:s.get(k) for k in keys} for s in scheduler.list(root)]

    @app.post("/api/schedules", status_code=201)
    def create_schedule(body:ScheduleRequest):
        return scheduler.add_managed(body.name, contract(body.definition), body.source, root,
            body.interval_minutes, timestamp(body.first_due), body.max_attempts, body.retry_minutes)

    @app.post("/api/schedules/run-due")
    def due(body:DueRequest):
        return scheduler.run_due(body.limit, managed_root=root)

    @app.post("/api/schedules/{name}/state")
    def schedule_state(name:str, body:ScheduleState):
        return scheduler.set_enabled(name, body.enabled, managed_root=root)

    @app.get("/api/schedules/{name}/history")
    def schedule_history(name:str):
        return scheduler.history(name, managed_root=root)

    app.mount("/static",StaticFiles(directory=HERE/"static"),name="static")
    return app

if __name__=="__main__":
    import uvicorn
    uvicorn.run(create_app(),host="127.0.0.1",port=8765)
