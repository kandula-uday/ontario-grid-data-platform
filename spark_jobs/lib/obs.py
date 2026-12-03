"""Structured JSON logging + run records (observability) for VOLTA jobs."""
import json
import logging
import os
import sys
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

CONTEXT = {}                       # stamped on every line (correlation)
_T0 = time.perf_counter()
_STARTED = datetime.now(timezone.utc)


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _ms(t0):
    return round((time.perf_counter() - t0) * 1000)


class JsonFormatter(logging.Formatter):
    def format(self, record):
        line = {
            "ts": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "event": getattr(record, "event", record.getMessage()),
        }
        line.update(CONTEXT)
        line.update(getattr(record, "fields", {}))
        if record.exc_info:
            line["error"] = {"type": record.exc_info[0].__name__,
                             "message": str(record.exc_info[1]),
                             "stack": self.formatException(record.exc_info)}
        return json.dumps(line, default=str)


class _StdoutHandler(logging.Handler):
    def emit(self, record):
        sys.stdout.write(self.format(record) + "\n")
        sys.stdout.flush()


def event(log, name, level=logging.INFO, **fields):
    log.log(level, name, extra={"event": name, "fields": fields})


def get_logger(job, run_ts=None):
    CONTEXT.update({
        "pipeline": "volta",
        "env": os.getenv("VOLTA_ENV", "local"),
        "job": job,
        "dag_id": os.getenv("AIRFLOW_CTX_DAG_ID"),
        "task_id": os.getenv("AIRFLOW_CTX_TASK_ID"),
        "run_id": os.getenv("AIRFLOW_CTX_DAG_RUN_ID") or f"manual-{uuid.uuid4().hex[:8]}",
        "try_number": os.getenv("AIRFLOW_CTX_TRY_NUMBER"),
        "run_ts": run_ts.isoformat() if run_ts else None,
    })
    log = logging.getLogger("volta")
    if not log.handlers:
        h = _StdoutHandler()
        h.setFormatter(JsonFormatter())
        log.addHandler(h)
        log.setLevel(os.getenv("LOG_LEVEL", "INFO"))
        log.propagate = False
    event(log, "job_started")
    return log


@contextmanager
def stage(log, name, **fields):
    """Time a step: logs <name>_started, then _finished (+ metrics put in the yielded dict) or _failed."""
    t0, metrics = time.perf_counter(), {}
    event(log, f"{name}_started", **fields)
    try:
        yield metrics
    except Exception:
        log.exception(f"{name}_failed", extra={
            "event": f"{name}_failed",
            "fields": {**fields, **metrics, "duration_ms": _ms(t0)}})
        raise
    event(log, f"{name}_finished", **{**fields, **metrics, "duration_ms": _ms(t0)})


RUN_SCHEMA = ("run_id string, pipeline string, env string, job string, dag_id string, "
              "task_id string, try_number string, run_ts string, status string, "
              "started_at string, finished_at string, duration_ms long, details string")
_RUN_COLS = [c.split()[0] for c in RUN_SCHEMA.split(", ")]


def write_run_record(spark, log, path, status, details):
    """Append one row per job run to the ops Delta table. Must never hide the job's real outcome."""
    rec = {**CONTEXT, "status": status, "started_at": _STARTED.isoformat(),
           "finished_at": _now(), "duration_ms": _ms(_T0),
           "details": json.dumps(details, default=str)}
    event(log, f"job_{status}", logging.INFO if status == "success" else logging.ERROR,
          duration_ms=rec["duration_ms"], **details)
    try:
        row = tuple(rec.get(c) for c in _RUN_COLS)
        spark.createDataFrame([row], RUN_SCHEMA).write.format("delta").mode("append").save(path)
    except Exception:
        log.warning("ops_record_write_failed", exc_info=True,
                    extra={"event": "ops_record_write_failed", "fields": {}})