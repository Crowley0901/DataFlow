"""Bounded CSV, XLSX and read-only SQLite ingestion with source row lineage."""
import csv
import hashlib
import io
import json
import math
import sqlite3
import zipfile
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

from .config import Source

MAX_FILE=10*1024*1024
MAX_SQLITE=100*1024*1024
MAX_UNCOMPRESSED=50*1024*1024
MAX_ROWS=50_000
MAX_COLUMNS=100
MAX_CELL=16_384
MAX_CELLS=1_000_000
MAX_TEXT_BYTES=20*1024*1024
RESERVED={"__source_record","__rule_ids","__severity","__drop_step"}

class DataError(ValueError):
    """Input exceeded limits or did not have a supported tabular shape."""

@dataclass
class Dataset:
    columns: list[str]
    rows: list[tuple[int,dict[str,str]]]
    digest: str
    label: str

def validate_header(header):
    if not 1<=len(header)<=MAX_COLUMNS:
        raise DataError(f"Expected 1–{MAX_COLUMNS} columns.")
    names=[]
    for name in header:
        if not isinstance(name,str) or not name.strip() or len(name)>128:
            raise DataError("Headers must be nonblank text of at most 128 characters.")
        if name!=name.strip():
            raise DataError("Headers may not have surrounding whitespace.")
        if name in RESERVED:
            raise DataError(f"Reserved column name: {name}")
        names.append(name)
    if len(set(names))!=len(names):
        raise DataError("Duplicate column names are not supported.")
    return names

def value_text(value):
    if value is None:
        result=""
    elif isinstance(value,bytes):
        raise DataError("Binary cells are not supported.")
    elif isinstance(value,bool):
        result="true" if value else "false"
    elif isinstance(value,(datetime,date)):
        result=value.isoformat()
    elif isinstance(value,float):
        if not math.isfinite(value):
            raise DataError("Non-finite numeric cells are not supported.")
        result=str(value)
    else:
        result=str(value)
    if len(result)>MAX_CELL:
        raise DataError(f"A cell exceeds {MAX_CELL} characters.")
    return result

def collect(header, iterator, label):
    columns=validate_header(header)
    rows=[]
    digest=hashlib.sha256()
    def feed(record):
        digest.update(json.dumps(record,ensure_ascii=False,separators=(",",":")).encode("utf-8")+b"\n")
    feed(columns)
    text_bytes=0
    for number,raw in enumerate(iterator,1):
        if number>MAX_ROWS:
            raise DataError(f"Input exceeds {MAX_ROWS} records.")
        if len(raw)!=len(columns):
            raise DataError(f"Data record {number} has {len(raw)} cells; expected {len(columns)}.")
        if number*len(columns)>MAX_CELLS:
            raise DataError("Dataset exceeds one million cells.")
        cells=[value_text(value) for value in raw]
        text_bytes+=sum(len(cell.encode("utf-8")) for cell in cells)
        if text_bytes>MAX_TEXT_BYTES:
            raise DataError("Dataset exceeds the decoded text budget.")
        feed(cells)
        rows.append((number,dict(zip(columns,cells))))
    return Dataset(columns,rows,digest.hexdigest(),label)

def read_csv(path):
    try:
        with path.open("r",encoding="utf-8-sig",newline="") as handle:
            # Python's parser reads records (possibly multiline), not physical lines.
            reader=csv.reader(handle,strict=True)
            header=next(reader,None)
            if header is None:
                raise DataError("CSV is empty.")
            return collect(header,reader,path.name)
    except (UnicodeDecodeError,csv.Error) as exc:
        raise DataError("CSV must be valid UTF-8 and well formed.") from exc

def read_xlsx(path,sheet):
    from openpyxl import load_workbook
    try:
        with zipfile.ZipFile(path) as archive:
            members=archive.infolist()
            if len(members)>1000 or sum(x.file_size for x in members)>MAX_UNCOMPRESSED:
                raise DataError("Workbook exceeds bounded ZIP expansion.")
            if any(x.flag_bits & 1 for x in members):
                raise DataError("Encrypted workbooks are not supported.")
        workbook=load_workbook(path,read_only=True,data_only=False,keep_links=False)
        try:
            if sheet and sheet not in workbook.sheetnames:
                raise DataError("Selected sheet does not exist.")
            ws=workbook[sheet] if sheet else workbook[workbook.sheetnames[0]]
            if ws.max_column and ws.max_column>MAX_COLUMNS:
                raise DataError("Workbook declares too many columns.")
            if ws.max_row and ws.max_row>MAX_ROWS+1:
                raise DataError("Workbook declares too many records.")
            # Reset untrusted dimensions to avoid silently truncating hidden cells.
            ws.reset_dimensions()
            records=ws.iter_rows()
            def cells(row):
                if len(row)>MAX_COLUMNS:
                    raise DataError("Workbook exceeds the column limit.")
                if any(cell.data_type=="f" for cell in row):
                    raise DataError("Formula cells are not evaluated; export values before ingestion.")
                return [cell.value for cell in row]
            first=next(records,None)
            if first is None:
                raise DataError("Workbook is empty.")
            header=cells(first)
            def data():
                for row in records:
                    values=cells(row)
                    if len(values)>len(header):
                        raise DataError("Workbook contains data outside the header width.")
                    yield values+[None]*(len(header)-len(values))
            return collect(header,data(),path.name+":"+ws.title)
        finally:
            workbook.close()
    except (zipfile.BadZipFile,KeyError,ValueError,OSError) as exc:
        if isinstance(exc,DataError):
            raise
        raise DataError("Unable to read workbook.") from exc

def read_sqlite(path,table):
    # The table name must correspond to a real table. Views and arbitrary SQL
    # are not supported. URI mode=ro never creates or writes the database.
    uri=path.resolve().as_uri()+"?mode=ro"
    try:
        conn=sqlite3.connect(uri,uri=True,timeout=5)
        try:
            conn.execute("PRAGMA query_only=ON")
            conn.execute("PRAGMA trusted_schema=OFF")
            conn.execute("BEGIN")
            remaining=[10000]
            def budget():
                remaining[0]-=1
                return remaining[0]<=0
            conn.set_progress_handler(budget,1000)
            found=conn.execute("SELECT type,sql FROM sqlite_master WHERE name=?",(table,)).fetchone()
            if not found or found[0]!="table" or table.lower().startswith("sqlite_") or (found[1] or "").upper().startswith("CREATE VIRTUAL TABLE"):
                raise DataError("Select an ordinary SQLite table, not a view or virtual table.")
            quoted='"'+table.replace('"','""')+'"'
            info=conn.execute(f"PRAGMA table_info({quoted})").fetchall()
            if not 1<=len(info)<=MAX_COLUMNS:
                raise DataError("SQLite table exceeds the column limit.")
            # Deterministic extraction requires an explicit primary key; otherwise
            # SQLite does not promise an order, affecting lineage and deduplication.
            pk=[r[1] for r in sorted((r for r in info if r[5]),key=lambda r:r[5])]
            if not pk:
                raise DataError("SQLite source requires a declared primary key for deterministic ordering.")
            pk_quoted=['"'+name.replace('"','""')+'"' for name in pk]
            if conn.execute(f"SELECT 1 FROM {quoted} WHERE "+" OR ".join(name+" IS NULL" for name in pk_quoted)+" LIMIT 1").fetchone():
                raise DataError("SQLite source primary key contains NULL; use a non-null key.")
            order=",".join(pk_quoted)
            sql=f"SELECT * FROM {quoted} ORDER BY {order} LIMIT ?"
            cursor=conn.execute(sql,(MAX_ROWS+1,))
            header=[d[0] for d in cursor.description]
            return collect(header,cursor,path.name+":"+table)
        finally:
            conn.close()
    except sqlite3.Error as exc:
        raise DataError("Unable to read the selected SQLite table.") from exc

def load_source(path,source:Source):
    path=Path(path)
    if not path.is_file():
        raise DataError("Source is not a regular file.")
    max_bytes=MAX_SQLITE if source.kind=="sqlite" else MAX_FILE
    if path.stat().st_size>max_bytes:
        raise DataError(f"Source exceeds {max_bytes//1024//1024} MiB.")
    if source.kind=="csv":
        return read_csv(path)
    if source.kind=="xlsx":
        return read_xlsx(path,source.sheet)
    # A WAL may contain committed pages outside the base DB. Bound it separately.
    wal=Path(str(path)+"-wal")
    if wal.is_file() and path.stat().st_size+wal.stat().st_size>MAX_SQLITE:
        raise DataError("SQLite database and WAL exceed the size limit.")
    return read_sqlite(path,source.table)
