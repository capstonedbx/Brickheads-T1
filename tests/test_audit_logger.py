import pytest

from mavenmarket.logging.audit import AUDIT_COLUMNS, AuditLogger, memory_sink


def make_logger(rows, sink=None):
    return AuditLogger(job="test_job", env="dev", user="tester", sink=sink or memory_sink(rows))


def test_success_row_has_counts_and_all_columns():
    rows = []
    audit = make_logger(rows)
    with audit.step("load", source="unit") as s:
        s.rows_in, s.rows_out = 10, 8
    assert len(rows) == 1
    row = rows[0]
    assert set(row) == set(AUDIT_COLUMNS)
    assert row["status"] == "SUCCESS"
    assert row["rows_dropped"] == 2
    assert row["end_ts"] >= row["start_ts"]
    assert row["error_traceback"] is None


def test_failure_logs_traceback_and_reraises():
    rows = []
    audit = make_logger(rows)
    with pytest.raises(ValueError):
        with audit.step("bad"):
            raise ValueError("boom")
    assert rows[0]["status"] == "FAILED"
    assert "ValueError: boom" in rows[0]["error_message"]
    assert "Traceback" in rows[0]["error_traceback"]


def test_failure_can_be_swallowed():
    rows = []
    audit = make_logger(rows)
    with audit.step("bad", reraise=False):
        raise RuntimeError("x")
    assert rows[0]["status"] == "FAILED"


def test_steps_share_run_id():
    rows = []
    audit = make_logger(rows)
    with audit.step("a"):
        pass
    with audit.step("b"):
        pass
    assert rows[0]["run_id"] == rows[1]["run_id"]


def test_broken_sink_does_not_hide_job_result():
    def broken(_row):
        raise IOError("table unavailable")
    audit = make_logger([], sink=broken)
    with audit.step("ok"):
        pass  # must not raise
