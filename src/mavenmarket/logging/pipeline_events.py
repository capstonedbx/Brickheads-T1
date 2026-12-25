"""Turn DLT event-log flow_progress records into audit_logs rows."""
from mavenmarket.logging.audit import AUDIT_COLUMNS


def latest_update_sql(event_log_table):
    return (f"SELECT origin.update_id AS update_id FROM {event_log_table} "
            "WHERE event_type = 'create_update' ORDER BY timestamp DESC LIMIT 1")


def flow_metrics_sql(event_log_table, update_id):
    return f"""
        SELECT origin.flow_name AS flow_name,
               min(timestamp) AS start_ts,
               max(timestamp) AS end_ts,
               -- the last flow_progress event often carries only metrics (status NULL), so take the last
               -- NON-null status, and report FAILED if the flow failed at any point in the update
               CASE WHEN count_if(details:flow_progress.status::string = 'FAILED') > 0 THEN 'FAILED'
                    ELSE max_by(details:flow_progress.status::string, timestamp)
                         FILTER (WHERE details:flow_progress.status IS NOT NULL) END AS status,
               sum(coalesce(details:flow_progress.metrics.num_output_rows::bigint, 0)) AS rows_out,
               sum(coalesce(details:flow_progress.data_quality.dropped_records::bigint, 0)) AS rows_dropped
        FROM {event_log_table}
        WHERE event_type = 'flow_progress' AND origin.update_id = '{update_id}'
        GROUP BY origin.flow_name
    """


def build_rows(records, run_id, job, env, user, update_id):
    """records: dicts with flow_name, start_ts, end_ts, status, rows_out, rows_dropped."""
    rows = []
    for r in records:
        status = "SUCCESS" if (r.get("status") or "").upper() == "COMPLETED" else (r.get("status") or "UNKNOWN")
        start, end = r.get("start_ts"), r.get("end_ts")
        duration = round((end - start).total_seconds(), 3) if start and end else None
        rows_out = r.get("rows_out")
        dropped = r.get("rows_dropped")
        rows_in = (rows_out or 0) + (dropped or 0) if rows_out is not None else None
        row = {
            "run_id": run_id, "job": job, "step": r.get("flow_name"), "env": env,
            "source": f"dlt_update:{update_id}", "status": status,
            "start_ts": start, "end_ts": end, "duration_s": duration,
            "rows_in": rows_in, "rows_out": rows_out, "rows_dropped": dropped,
            "error_message": None if status == "SUCCESS" else f"flow status {r.get('status')}",
            "error_traceback": None, "user": user,
        }
        rows.append({c: row[c] for c in AUDIT_COLUMNS})
    return rows
