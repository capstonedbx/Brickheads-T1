"""Structured audit logging: every step writes one row to {catalog}.audit.audit_logs.

Usage:
    audit = AuditLogger(job="ingest_bronze", env=cfg.env, sink=delta_sink(spark, cfg.audit_table))
    with audit.step("customers", source="landing/customers") as s:
        df = ...
        s.rows_in = df.count()
        ...
        s.rows_out = written
"""
import logging
import traceback
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

AUDIT_COLUMNS = (
    "run_id", "job", "step", "env", "source", "status",
    "start_ts", "end_ts", "duration_s",
    "rows_in", "rows_out", "rows_dropped",
    "error_message", "error_traceback", "user",
)

AUDIT_DDL = (
    "run_id STRING, job STRING, step STRING, env STRING, source STRING, status STRING, "
    "start_ts TIMESTAMP, end_ts TIMESTAMP, duration_s DOUBLE, "
    "rows_in BIGINT, rows_out BIGINT, rows_dropped BIGINT, "
    "error_message STRING, error_traceback STRING, user STRING"
)


class StepContext:
    """Mutable holder the caller fills with row counts inside a step."""

    def __init__(self):
        self.rows_in = None
        self.rows_out = None
        self.rows_dropped = None


class AuditLogger:
    def __init__(self, job, env, sink, user=None, run_id=None):
        self.job = job
        self.env = env
        self.sink = sink
        self.user = user
        self.run_id = run_id or str(uuid.uuid4())
        self.log = logging.getLogger(f"mavenmarket.{job}")
        if not self.log.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(logging.Formatter(
                "%(asctime)s %(levelname)s %(name)s run=" + self.run_id[:8] + " %(message)s"))
            self.log.addHandler(handler)
            self.log.setLevel(logging.INFO)

    @contextmanager
    def step(self, step, source=None, reraise=True):
        ctx = StepContext()
        start = datetime.now(timezone.utc)
        self.log.info("START step=%s source=%s", step, source)
        status, err_msg, err_tb = "SUCCESS", None, None
        try:
            yield ctx
        except Exception as exc:  # noqa: BLE001 - we log then re-raise
            status, err_msg, err_tb = "FAILED", f"{type(exc).__name__}: {exc}", traceback.format_exc()
            self.log.error("FAILED step=%s error=%s", step, err_msg)
            if reraise:
                raise
        finally:
            end = datetime.now(timezone.utc)
            dropped = ctx.rows_dropped
            if dropped is None and ctx.rows_in is not None and ctx.rows_out is not None:
                dropped = ctx.rows_in - ctx.rows_out
            row = {
                "run_id": self.run_id, "job": self.job, "step": step, "env": self.env,
                "source": source, "status": status,
                "start_ts": start, "end_ts": end,
                "duration_s": round((end - start).total_seconds(), 3),
                "rows_in": ctx.rows_in, "rows_out": ctx.rows_out, "rows_dropped": dropped,
                "error_message": err_msg, "error_traceback": err_tb, "user": self.user,
            }
            self.log.info("END step=%s status=%s rows_in=%s rows_out=%s duration=%ss",
                          step, status, ctx.rows_in, ctx.rows_out, row["duration_s"])
            try:
                self.sink(row)
            except Exception as sink_exc:  # never let logging hide the real error
                self.log.error("audit sink failed: %s", sink_exc)


def delta_sink(spark, table):
    """Sink that appends one row to a Delta table (created on first write)."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({AUDIT_DDL}) "
              "COMMENT 'Structured audit log for all Maven Market jobs'")

    def _write(row):
        df = spark.createDataFrame([tuple(row[c] for c in AUDIT_COLUMNS)], AUDIT_DDL)
        df.write.mode("append").saveAsTable(table)

    return _write


def memory_sink(store):
    """Sink for tests: appends rows to a python list."""
    return store.append
