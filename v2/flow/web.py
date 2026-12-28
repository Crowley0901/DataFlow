"""Local-only browser workbench. Not a public upload or multi-user service."""
import json
import os
import sqlite3
from pathlib import Path

from fastapi import FastAPI, Request, HTTPException
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from starlette.middleware.trustedhost import TrustedHostMiddleware

from . import __version__
from .config import Pipeline
from .engine import run
from .schedule import Scheduler
from .source import load_source, DataError
from .store import Store

HERE = Path(__file__).resolve().parent
EXAMPLES = HERE.parent / "examples"
SOURCE_EXTENSIONS = {"csv": {".csv"}, "xlsx": {".xlsx"}, "sqlite": {".db", ".sqlite", ".sqlite3"}}
MAX_BODY = 300 * 1024

class RunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    definition: str = Field(min_length=2, max_length=256*1024)
    source: str = Field(min_length=1,max_length=255)

class Definition(BaseModel):
    model_config = ConfigDict(extra="forbid")
    definition: str = Field(min_length=2,max_length=256*1024)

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
        path=root/name
        if name in {".",".."} or "/" in name or "\\" in name or path.is_symlink() or not path.is_file():
            raise DataError("Choose a regular source file from the configured input directory.")
        if path.resolve().parent!=root or path.suffix.lower() not in SOURCE_EXTENSIONS[kind]:
            raise DataError("Source file does not match the contract's declared type.")
        return path

    @app.get("/")
    def index():
        return FileResponse(HERE/"static"/"index.html")

    @app.get("/api/setup")
    def setup():
        extensions=set().union(*SOURCE_EXTENSIONS.values())
        sources=sorted(p.name for p in root.iterdir() if p.suffix.lower() in extensions and not p.is_symlink() and p.is_file())
        return {"version":__version__,"sources":sources[:500],"sample": (EXAMPLES/"sales_pipeline.json").read_text(encoding="utf-8")}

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

    @app.get("/api/schedules")
    def schedules():
        # Expose only operational status, never absolute local source paths.
        keys=("name","enabled","next_due","active_status","retry_at","interval_seconds")
        return [{k:s.get(k) for k in keys} for s in scheduler.list()]

    app.mount("/static",StaticFiles(directory=HERE/"static"),name="static")
    return app

if __name__=="__main__":
    import uvicorn
    uvicorn.run(create_app(),host="127.0.0.1",port=8765)
