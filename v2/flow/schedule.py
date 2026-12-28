"""Durable local interval schedules with transactional claims and attempt history."""
import re
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from time import time

from pydantic import ValidationError
from .config import Pipeline
from .engine import run
from .source import DataError, load_source

SOURCE_EXTENSIONS = {"csv": {".csv"}, "xlsx": {".xlsx"}, "sqlite": {".db", ".sqlite", ".sqlite3"}}
NAME = re.compile(r"[a-z][a-z0-9_-]{0,63}\Z")
SCHEMA = """
CREATE TABLE IF NOT EXISTS schedules (
    name TEXT PRIMARY KEY, pipeline_path TEXT NOT NULL, source_path TEXT NOT NULL,
    interval_seconds INTEGER NOT NULL CHECK(interval_seconds >= 60),
    next_due INTEGER NOT NULL, max_attempts INTEGER NOT NULL CHECK(max_attempts BETWEEN 1 AND 5),
    retry_seconds INTEGER NOT NULL CHECK(retry_seconds >= 60), enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0,1))
);
CREATE TABLE IF NOT EXISTS schedule_contracts (
    name TEXT PRIMARY KEY REFERENCES schedules(name), definition TEXT NOT NULL,
    input_root TEXT NOT NULL, source_name TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS schedule_slots (
    schedule TEXT NOT NULL REFERENCES schedules(name), due INTEGER NOT NULL,
    coalesced INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL CHECK(status IN
      ('running','retry_wait','passed','gate_failed','failed','abandoned')),
    attempts INTEGER NOT NULL, retry_at INTEGER, run_id TEXT REFERENCES runs(id),
    previous_run_id TEXT REFERENCES runs(id), PRIMARY KEY(schedule,due)
);
CREATE UNIQUE INDEX IF NOT EXISTS schedule_active_slot ON schedule_slots(schedule)
    WHERE status IN ('running','retry_wait');
CREATE TABLE IF NOT EXISTS schedule_attempts (
    schedule TEXT NOT NULL, due INTEGER NOT NULL, attempt INTEGER NOT NULL,
    started INTEGER NOT NULL, ended INTEGER, status TEXT NOT NULL, error TEXT,
    PRIMARY KEY(schedule,due,attempt), FOREIGN KEY(schedule,due) REFERENCES schedule_slots(schedule,due)
);
"""


def load_pipeline(path):
    p = Path(path)
    if p.stat().st_size > 256 * 1024:
        raise DataError("Pipeline configuration exceeds 256 KiB.")
    return Pipeline.model_validate_json(p.read_text(encoding="utf-8"))


def managed_source(root, name, kind):
    root = Path(root)
    path = root / name
    if (root.resolve() != root or not root.is_dir() or not name or name in {".", ".."}
            or "/" in name or chr(92) in name or chr(0) in name or path.is_symlink()
            or not path.is_file() or path.resolve().parent != root
            or path.suffix.lower() not in SOURCE_EXTENSIONS[kind]):
        raise DataError("Choose a regular matching source file in the configured input directory.")
    return path


def timestamp(value):
    """Require explicit timezone; keep UTC integer-second scheduling semantics."""
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None or dt.microsecond:
            raise ValueError
        return int(dt.timestamp())
    except (ValueError, OverflowError, OSError) as exc:
        raise DataError("Use an ISO-8601 timestamp with timezone and whole seconds.") from exc


def iso(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat().replace("+00:00", "Z") if epoch is not None else None


class Scheduler:
    def __init__(self, store, clock=time):
        self.store, self.clock = store, clock
        conn = store.connect()
        try:
            conn.executescript(SCHEMA)
        finally:
            conn.close()

    @contextmanager
    def transaction(self):
        conn = self.store.connect()
        try:
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    def add(self, name, pipeline, source, interval_minutes, first_due, max_attempts=3, retry_minutes=5):
        if not NAME.fullmatch(name):
            raise DataError("Schedule name must be 1–64 lowercase letters, digits, underscores or hyphens, starting with a letter.")
        if not 1 <= interval_minutes <= 525600 or not 1 <= retry_minutes <= 1440 or not 1 <= max_attempts <= 5:
            raise DataError("Interval: 1–525600 min; retry: 1–1440 min; attempts: 1–5.")
        pipeline, source = str(Path(pipeline).resolve()), str(Path(source).resolve())
        load_pipeline(pipeline)
        with self.transaction() as conn:
            if conn.execute("SELECT 1 FROM schedules WHERE name=?", (name,)).fetchone():
                raise DataError("Schedule already exists; names cannot be overwritten.")
            conn.execute("INSERT INTO schedules VALUES(?,?,?,?,?,?,?,1)",
                         (name, pipeline, source, interval_minutes*60, first_due, max_attempts, retry_minutes*60))
        return {"name":name,"next_due":iso(first_due),"enabled":True}

    def add_managed(self, name, pipe, source_name, root, interval_minutes, first_due, max_attempts=3, retry_minutes=5):
        if not NAME.fullmatch(name):
            raise DataError("Invalid schedule name.")
        if not 1 <= interval_minutes <= 525600 or not 1 <= retry_minutes <= 1440 or not 1 <= max_attempts <= 5:
            raise DataError("Interval: 1–525600 min; retry: 1–1440 min; attempts: 1–5.")
        root = str(root)
        managed_source(root, source_name, pipe.source.kind)
        definition = pipe.model_dump_json(exclude_none=True)
        if len(definition.encode("utf-8")) > 256 * 1024:
            raise DataError("Normalized contract exceeds 256 KiB.")
        with self.transaction() as conn:
            if conn.execute("SELECT 1 FROM schedules WHERE name=?", (name,)).fetchone():
                raise DataError("Schedule already exists; names cannot be overwritten.")
            conn.execute("INSERT INTO schedules VALUES(?,?,?,?,?,?,?,1)",
                         (name, "", "", interval_minutes*60, first_due, max_attempts, retry_minutes*60))
            conn.execute("INSERT INTO schedule_contracts VALUES(?,?,?,?)", (name, definition, root, source_name))
        return {"name":name,"next_due":iso(first_due),"enabled":True}

    def set_enabled(self, name, enabled, managed_root=None):
        with self.transaction() as conn:
            query = "UPDATE schedules SET enabled=? WHERE name=?"
            args = (int(enabled), name)
            if managed_root is not None:
                query += " AND EXISTS(SELECT 1 FROM schedule_contracts c WHERE c.name=schedules.name AND c.input_root=?)"
                args += (str(managed_root),)
            if not conn.execute(query, args).rowcount:
                raise DataError("Schedule not found.")
        return {"name":name,"enabled":enabled}

    def list(self, managed_root=None):
        conn = self.store.connect()
        try:
            rows = [dict(r) for r in conn.execute("""SELECT s.*, q.status AS active_status, q.due AS active_due,
                q.retry_at, c.input_root AS managed_root FROM schedules s LEFT JOIN schedule_contracts c ON c.name=s.name LEFT JOIN schedule_slots q ON q.schedule=s.name
                AND q.status IN ('running','retry_wait') ORDER BY s.name""")]
            for row in rows:
                row["enabled"] = bool(row["enabled"])
                row["managed"] = managed_root is not None and row.pop("managed_root") == str(managed_root)
                row.pop("managed_root", None)
                for key in ("next_due","active_due","retry_at"):
                    row[key] = iso(row[key])
            return rows
        finally:
            conn.close()

    def claim(self, now=None, managed_root=None):
        """Claim exactly one eligible occurrence under a write lock.

        An interrupted running attempt is never automatically reclaimed. Future
        occurrences coalesce when the previous slot has been resolved.
        """
        now = int(self.clock()) if now is None else now
        with self.transaction() as conn:
            scope = " AND c.input_root=?" if managed_root is not None else ""
            args = (now, now) + ((str(managed_root),) if managed_root is not None else ())
            found = conn.execute("""SELECT s.*, q.due AS slot_due, q.attempts AS slot_attempts,
                q.coalesced AS slot_coalesced, c.definition, c.input_root, c.source_name
                FROM schedules s LEFT JOIN schedule_contracts c ON c.name=s.name LEFT JOIN schedule_slots q
                ON q.schedule=s.name AND q.status IN ('running','retry_wait')
                WHERE s.enabled=1 AND ((q.status='retry_wait' AND q.retry_at<=?)
                    OR (q.status IS NULL AND s.next_due<=?))
                """ + scope + " ORDER BY COALESCE(q.retry_at,s.next_due),s.name LIMIT 1", args).fetchone()
            if found is None:
                return None
            job = dict(found)
            if job["slot_due"] is None:
                skipped = (now-job["next_due"])//job["interval_seconds"]
                due = job["next_due"] + skipped*job["interval_seconds"]
                attempt = 1
                conn.execute("INSERT INTO schedule_slots(schedule,due,coalesced,status,attempts) VALUES(?,?,?,'running',1)",
                             (job["name"],due,skipped))
                conn.execute("UPDATE schedules SET next_due=? WHERE name=?", (due+job["interval_seconds"],job["name"]))
            else:
                due, skipped, attempt = job["slot_due"], job["slot_coalesced"], job["slot_attempts"]+1
                conn.execute("UPDATE schedule_slots SET status='running',attempts=?,retry_at=NULL WHERE schedule=? AND due=?",
                             (attempt,job["name"],due))
            conn.execute("INSERT INTO schedule_attempts(schedule,due,attempt,started,status) VALUES(?,?,?,?,'running')",
                         (job["name"],due,attempt,now))
            return {**job,"due":due,"attempt":attempt,"coalesced":skipped}

    def _finish(self, conn, job, status, ended, run_id=None, error=None, retry_at=None):
        previous = None
        if run_id:
            row = conn.execute("""SELECT run_id FROM schedule_slots WHERE schedule=? AND due<? AND status='passed'
                ORDER BY due DESC LIMIT 1""", (job["name"],job["due"])).fetchone()
            previous = row["run_id"] if row else None
        args = (job["name"],job["due"],job["attempt"])
        n = conn.execute("""UPDATE schedule_slots SET status=?,retry_at=?,run_id=?,previous_run_id=?
           WHERE schedule=? AND due=? AND attempts=? AND status='running'""",
           (status,retry_at,run_id,previous,*args)).rowcount
        if n != 1:
            raise DataError("Attempt is no longer claimed; run was not committed.")
        n = conn.execute("""UPDATE schedule_attempts SET ended=?,status=?,error=?
           WHERE schedule=? AND due=? AND attempt=? AND status='running'""", (ended,status,error,*args)).rowcount
        if n != 1:
            raise DataError("Attempt audit row is missing.")

    def execute(self, job):
        # Only pre-publication input errors are retried. Never retry uncertain storage failures.
        base = {"name":job["name"],"due":iso(job["due"]),"attempt":job["attempt"],"coalesced":job["coalesced"]}
        try:
            if job.get("definition") is not None:
                pipe = Pipeline.model_validate_json(job["definition"])
                path = managed_source(job["input_root"], job["source_name"], pipe.source.kind)
            else:
                pipe = load_pipeline(job["pipeline_path"])
                path = job["source_path"]
            data = load_source(path,pipe.source)
            result = run(data,pipe)
        except (ValidationError, DataError, OSError, UnicodeError) as exc:
            ended = int(self.clock())
            retry = job["attempt"] < job["max_attempts"]
            status = "retry_wait" if retry else "failed"
            retry_at = ended+job["retry_seconds"] if retry else None
            # Do not store raw cell values or full exception tracebacks.
            error = type(exc).__name__
            with self.transaction() as conn:
                self._finish(conn,job,status,ended,error=error,retry_at=retry_at)
            return {**base,"status":status,"error":error,"retry_at":iso(retry_at)}
        status = "passed" if result.report["gate_passed"] else "gate_failed"
        def complete(conn, ident):
            self._finish(conn,job,status,int(self.clock()),run_id=ident)
        saved = self.store.save(pipe,data,result,on_save=complete)
        return {**base,"status":status,"run_id":saved["run_id"]}

    def run_due(self, limit=20, managed_root=None):
        if not 1 <= limit <= 100:
            raise DataError("Due-run limit must be 1–100.")
        now = int(self.clock())
        outcomes = []
        for _ in range(limit):
            job = self.claim(now, managed_root)
            if job is None:
                break
            outcomes.append(self.execute(job))
        return outcomes

    def abandon(self, name, due, reason):
        """Operator confirms worker stopped; an old worker cannot commit after abandonment."""
        if not 1 <= len(reason.strip()) <= 200:
            raise DataError("A recovery reason of 1–200 characters is required.")
        with self.transaction() as conn:
            row = conn.execute("SELECT attempts FROM schedule_slots WHERE schedule=? AND due=? AND status='running'",
                               (name,due)).fetchone()
            if row is None:
                raise DataError("No running attempt for this occurrence.")
            self._finish(conn,{"name":name,"due":due,"attempt":row["attempts"]},"abandoned",int(self.clock()),error=reason.strip())
        return {"name":name,"due":iso(due),"status":"abandoned"}

    def history(self, name, limit=50, managed_root=None):
        if not 1 <= limit <= 500:
            raise DataError("History limit must be 1–500.")
        conn = self.store.connect()
        try:
            if managed_root is not None and not conn.execute(
                "SELECT 1 FROM schedule_contracts WHERE name=? AND input_root=?", (name, str(managed_root))
            ).fetchone():
                raise DataError("Schedule not found.")
            rows = [dict(r) for r in conn.execute("""SELECT q.*, a.attempt,a.started,a.ended,a.status AS attempt_status,a.error
                FROM schedule_slots q JOIN schedule_attempts a ON a.schedule=q.schedule AND a.due=q.due
                WHERE q.schedule=? ORDER BY q.due DESC,a.attempt DESC LIMIT ?""", (name,limit))]
            for row in rows:
                for key in ("due","retry_at","started","ended"):
                    row[key] = iso(row[key])
                if managed_root is not None and row["error"]:
                    row["error"] = "Attempt abandoned" if row["attempt_status"] == "abandoned" else "Input or configuration error"
            return rows
        finally:
            conn.close()

    def drift(self, name, due):
        conn = self.store.connect()
        try:
            row = conn.execute("SELECT run_id,previous_run_id FROM schedule_slots WHERE schedule=? AND due=?", (name,due)).fetchone()
            if not row or not row["run_id"] or not row["previous_run_id"]:
                raise DataError("This occurrence has no completed run and previous passing baseline pair.")
        finally:
            conn.close()
        return self.store.compare(row["previous_run_id"],row["run_id"])
