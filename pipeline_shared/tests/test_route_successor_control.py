from __future__ import annotations

import csv
import json
import os
import time

from pipeline_shared.audit_gridserve_successor_control_incident import summarize_messages
from pipeline_shared.wait_for_scheduler_readiness import ready


def test_readiness_helper_accepts_fresh_exact_state(tmp_path):
    progress = tmp_path / "scheduler.progress.json"
    state = tmp_path / "scheduler_state.csv"
    progress.write_text(json.dumps({"status": "completed"}), encoding="utf-8")
    with state.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["task_key", "route_status"])
        writer.writeheader()
        writer.writerow({"task_key": "x", "route_status": "completed"})
    assert ready(progress, state, 1, 120)
    assert not ready(progress, state, 2, 120)


def test_readiness_helper_rejects_stale_preflight(tmp_path):
    progress = tmp_path / "scheduler.progress.json"
    state = tmp_path / "scheduler_state.csv"
    progress.write_text(json.dumps({"status": "running"}), encoding="utf-8")
    state.write_text("task_key,route_status\nx,running\n", encoding="utf-8-sig")
    stale = time.time() - 300
    os.utime(progress, (stale, stale))
    os.utime(state, (stale, stale))
    assert not ready(progress, state, 1, 120)


def test_incident_summary_extracts_restart_max_and_root_cause():
    records = [
        {"MESSAGE": "service: start-post operation timed out", "__REALTIME_TIMESTAMP": "10"},
        {"MESSAGE": "SyntaxError: invalid syntax", "__REALTIME_TIMESTAMP": "11"},
        {"MESSAGE": "Scheduled restart job, restart counter is at 759", "__REALTIME_TIMESTAMP": "12"},
        {"MESSAGE": "Scheduled restart job, restart counter is at 760", "__REALTIME_TIMESTAMP": "13"},
    ]
    result = summarize_messages(records)
    assert result["start_post_timeout_count"] == 1
    assert result["readiness_syntax_error_count"] == 1
    assert result["scheduled_restart_message_count"] == 2
    assert result["historical_restart_counter_max"] == 760
