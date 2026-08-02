from __future__ import annotations

import csv
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from zoneinfo import ZoneInfo

from pipeline_shared import build_multi_region_composite_route_control as composite_control
from pipeline_shared import latin_america_google_route_scheduler as scheduler
from pipeline_shared.build_multi_region_route_base_completed import (
    select_completed_road_valid,
)
from pipeline_shared.build_multi_region_composite_route_control import (
    validate_component,
)
from pipeline_shared.deploy_latin_america_route_server import (
    scheduler_readiness_code,
)
from pipeline_shared.latin_america_google_route_scheduler import (
    load_tasks,
    local_window_info,
)
from pipeline_shared.multi_region_route_scope import parse_timezone_source
from pipeline_shared.pull_multi_region_route_results import (
    remote_builder_script,
    safe_systemd_unit,
)
from pipeline_shared.validate_multi_region_route_results import (
    composite_terminal_control_issues,
    terminal_unit_identity_issues,
)


def test_timezone_source_contains_representative_route_countries():
    mappings = parse_timezone_source(
        Path("全球时区对照表.md")
    )
    assert mappings["CAN"]
    assert mappings["AUS"]
    assert mappings["NPL"]
    assert mappings["BRA"]
    for value in (mappings["CAN"], mappings["AUS"], mappings["NPL"], mappings["BRA"]):
        ZoneInfo(value)


def test_scheduler_window_uses_country_iana_time():
    task = {
        "timezone_obj": ZoneInfo("Asia/Kathmandu"),
        "window_start_time": datetime.strptime("01:00", "%H:%M").time(),
        "window_end_time": datetime.strptime("05:00", "%H:%M").time(),
    }
    # 2026-07-30 02:30 in Nepal.
    result = local_window_info(
        task, datetime(2026, 7, 29, 20, 45, tzinfo=timezone.utc)
    )
    assert result["window_state"] == "active"
    assert result["local_now"].strftime("%H:%M") == "02:30"
    assert result["local_window_end"].strftime("%H:%M") == "05:00"


@pytest.mark.parametrize("iso3", ["USA", "PRK"])
def test_scheduler_rejects_hard_excluded_country(tmp_path, iso3):
    matching = tmp_path / "matching.csv"
    matching.write_text("origin_index\n1\n", encoding="utf-8")
    manifest = tmp_path / "tasks.csv"
    fields = [
        "task_key",
        "region_group",
        "country_code",
        "station_type",
        "timezone_name",
        "window_start_local",
        "window_end_local",
        "queue_order",
        "origin_rows",
        "candidate_rows",
        "matching_csv",
        "matching_sha256",
        "route_all_csv",
        "route_best_csv",
        "route_progress_json",
        "route_qa_json",
        "status",
    ]
    with manifest.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerow(
            {
                "task_key": "{}_PTR".format(iso3),
                "region_group": "MULTI",
                "country_code": iso3,
                "station_type": "PTR",
                "timezone_name": "Etc/UTC",
                "window_start_local": "01:00",
                "window_end_local": "05:00",
                "queue_order": 1,
                "origin_rows": 1,
                "candidate_rows": 1,
                "matching_csv": str(matching),
                "matching_sha256": "x",
                "route_all_csv": str(tmp_path / "all.csv"),
                "route_best_csv": str(tmp_path / "best.csv"),
                "route_progress_json": str(tmp_path / "progress.json"),
                "route_qa_json": str(tmp_path / "qa.json"),
                "status": "completed",
            }
        )
    with pytest.raises(ValueError, match="excluded country"):
        load_tasks(manifest, [])


def test_scheduler_live_runtime_detail_overrides_orphan_message(monkeypatch):
    task = {
        "task_key": "TEST__AAA_PTR",
        "region_group": "TEST",
        "country_code": "AAA",
        "station_type": "PTR",
        "timezone_name": "Etc/UTC",
        "timezone_obj": ZoneInfo("Etc/UTC"),
        "window_start_local": "01:00",
        "window_end_local": "05:00",
        "window_start_time": datetime.strptime("01:00", "%H:%M").time(),
        "window_end_time": datetime.strptime("05:00", "%H:%M").time(),
        "candidate_rows": 2,
        "matching_sha256": "abc",
        "matching_csv": "matching.csv",
        "route_all_csv": "all.csv",
        "route_best_csv": "best.csv",
        "route_progress_json": "progress.json",
        "route_qa_json": "qa.json",
    }
    monkeypatch.setattr(
        scheduler,
        "inspect_task",
        lambda _task: {
            "status": "paused",
            "detail": "Progress says running but no live child is registered after scheduler startup.",
            "current_matching_sha256": "abc",
            "processed": 1,
            "success": 1,
            "failure": 0,
        },
    )

    row = scheduler.state_rows(
        [task],
        datetime(2026, 7, 30, 2, 0, tzinfo=timezone.utc),
        {
            task["task_key"]: {
                "worker_slot": 2,
                "pid": 12345,
            }
        },
    )[0]

    assert row["route_status"] == "running"
    assert row["completion_detail"] == (
        "Live child registered by the current scheduler "
        "in worker slot 2 with PID 12345."
    )


def test_base_completed_scope_keeps_only_terminal_road_valid_tasks():
    tasks = [
        {
            "task_key": "R__AAA_PTR",
            "region_group": "R",
            "country_code": "AAA",
            "candidate_rows": "2",
            "matching_sha256": "aaa",
        },
        {
            "task_key": "R__BBB_PTR",
            "region_group": "R",
            "country_code": "BBB",
            "candidate_rows": "2",
            "matching_sha256": "bbb",
        },
        {
            "task_key": "R__CCC_PTR",
            "region_group": "R",
            "country_code": "CCC",
            "candidate_rows": "2",
            "matching_sha256": "ccc",
        },
    ]
    states = [
        {
            "task_key": "R__AAA_PTR",
            "route_status": "completed",
            "processed_candidate_rows": "2",
            "success_candidate_rows": "2",
            "failure_candidate_rows": "0",
            "total_candidate_rows": "2",
            "matching_sha256": "aaa",
            "current_matching_sha256": "aaa",
        },
        {
            "task_key": "R__BBB_PTR",
            "route_status": "completed",
            "processed_candidate_rows": "2",
            "success_candidate_rows": "1",
            "failure_candidate_rows": "1",
            "total_candidate_rows": "2",
            "matching_sha256": "bbb",
            "current_matching_sha256": "bbb",
        },
        {
            "task_key": "R__CCC_PTR",
            "route_status": "not_started",
            "processed_candidate_rows": "0",
            "success_candidate_rows": "0",
            "failure_candidate_rows": "0",
            "total_candidate_rows": "2",
            "matching_sha256": "ccc",
            "current_matching_sha256": "ccc",
        },
    ]
    sampling = [
        {
            "region_group": "R",
            "country_code": "AAA",
            "canonical_road_sampling_acceptable": "True",
        },
        {
            "region_group": "R",
            "country_code": "BBB",
            "canonical_road_sampling_acceptable": "False",
        },
        {
            "region_group": "R",
            "country_code": "CCC",
            "canonical_road_sampling_acceptable": "True",
        },
    ]
    selected_tasks, selected_states = select_completed_road_valid(
        tasks, states, sampling
    )
    assert [row["task_key"] for row in selected_tasks] == ["R__AAA_PTR"]
    assert [row["task_key"] for row in selected_states] == ["R__AAA_PTR"]


def test_server_readiness_gate_uses_runtime_manifest_count_argument():
    code = scheduler_readiness_code()
    assert "int(sys.argv[4])" in code
    assert "len(r)==n" in code
    assert "len(r)==409" not in code


def test_route_return_terminal_evidence_uses_selected_systemd_units():
    class Args:
        remote_root = "/root/test"
        expected_task_count = 198
        remote_task_manifest_name = "tasks.csv"
        remote_scheduler_progress_name = "scheduler.progress.json"
        remote_scheduler_qa_name = "scheduler.qa.json"
        remote_state_name = "scheduler_state.csv"
        remote_watchdog_progress_name = "watchdog.progress.json"
        remote_watchdog_qa_name = "watchdog.qa.json"
        remote_watchdog_incidents_name = "watchdog_incidents.csv"
        remote_scheduler_service_name = "aaacdeim-repair.service"
        remote_watchdog_timer_name = "aaacdeim-repair-watchdog.timer"
        run_tag = "repair"

    code = remote_builder_script(Args())
    assert 'unit_properties(\n        "aaacdeim-repair.service"' in code
    assert 'unit_properties(\n        "aaacdeim-repair-watchdog.timer"' in code
    assert '"scheduler_service_name": "aaacdeim-repair.service"' in code
    assert '"watchdog_timer_name": "aaacdeim-repair-watchdog.timer"' in code


def test_route_return_rejects_unsafe_systemd_unit_names():
    assert safe_systemd_unit("aaacdeim-repair.service", ".service") == (
        "aaacdeim-repair.service"
    )
    with pytest.raises(ValueError, match="Unsafe systemd unit"):
        safe_systemd_unit("aaacdeim-repair.service; reboot", ".service")


def test_route_validator_rejects_wrong_terminal_systemd_units():
    evidence = {
        "scheduler_service_name": "aaacdeim-repair.service",
        "watchdog_timer_name": "aaacdeim-repair-watchdog.timer",
    }
    assert terminal_unit_identity_issues(
        evidence,
        "aaacdeim-repair.service",
        "aaacdeim-repair-watchdog.timer",
    ) == []
    assert terminal_unit_identity_issues(
        evidence,
        "aaacdeim-old.service",
        "aaacdeim-old-watchdog.timer",
    ) == [
        "terminal_scheduler_service_name_mismatch",
        "terminal_watchdog_timer_name_mismatch",
    ]


def test_composite_control_accepts_valid_zero_counts(tmp_path):
    evidence_path = tmp_path / "evidence.json"
    qa_path = tmp_path / "qa.json"
    evidence_path.write_text(
        json.dumps(
            {
                "terminal": True,
                "scheduler_status": "completed",
                "scheduler_total_items": 22,
                "scheduler_success_count": 22,
                "scheduler_failure_count": 0,
                "configured_active_key_count": 3,
                "configured_reserve_key_count": 1,
                "scheduler_service": {"NRestarts": "0", "ExecMainStatus": "0"},
                "disk_usage": {"free_bytes": 3_000_000_000},
                "watchdog_incidents": [],
            }
        ),
        encoding="utf-8",
    )
    qa_path.write_text(
        json.dumps(
            {
                "status": "completed",
                "error_count": 0,
                "output_row_count": 22,
                "failed_task_count": 0,
                "nonbenign_watchdog_incident_count": 0,
            }
        ),
        encoding="utf-8",
    )
    _evidence, _qa, run = validate_component(
        "continuation", 22, evidence_path, qa_path
    )
    assert run["task_count"] == 22
    assert run["watchdog_incident_count"] == 0


def test_composite_terminal_validator_reconciles_contributing_runs():
    digest = "a" * 64
    evidence = {
        "scope_kind": "canonical_composite",
        "contributing_runs": [
            {
                "name": name,
                "task_count": count,
                "terminal": True,
                "scheduler_status": "completed",
                "scheduler_failure_count": 0,
                "validation_status": "completed",
                "validation_error_count": 0,
                "terminal_evidence_sha256": digest,
                "validation_qa_sha256": digest,
            }
            for name, count in (("base", 189), ("continuation", 22), ("repair", 198))
        ],
    }
    assert composite_terminal_control_issues(evidence, 409) == []
    evidence["contributing_runs"][2]["task_count"] = 197
    assert "terminal_composite_task_count_mismatch" in (
        composite_terminal_control_issues(evidence, 409)
    )


def test_composite_control_builder_emits_409_terminal_evidence(tmp_path, monkeypatch):
    manifest = tmp_path / "manifest.csv"
    state = tmp_path / "state.csv"
    with manifest.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["task_key"])
        writer.writeheader()
        writer.writerows({"task_key": f"task_{index}"} for index in range(409))
    with state.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["task_key", "route_status"])
        writer.writeheader()
        writer.writerows(
            {"task_key": f"task_{index}", "route_status": "completed"}
            for index in range(409)
        )
    component_args = []
    for name, count in (("base", 189), ("continuation", 22), ("repair", 198)):
        evidence = tmp_path / f"{name}_evidence.json"
        qa = tmp_path / f"{name}_qa.json"
        evidence.write_text(
            json.dumps(
                {
                    "terminal": True,
                    "scheduler_status": "completed",
                    "scheduler_total_items": count,
                    "scheduler_success_count": count,
                    "scheduler_failure_count": 0,
                    "configured_active_key_count": 3,
                    "configured_reserve_key_count": 1,
                    "scheduler_service": {"NRestarts": "0", "ExecMainStatus": "0"},
                    "disk_usage": {"free_bytes": 3_000_000_000},
                    "watchdog_incidents": [],
                }
            ),
            encoding="utf-8",
        )
        qa.write_text(
            json.dumps(
                {
                    "status": "completed",
                    "error_count": 0,
                    "output_row_count": count,
                    "failed_task_count": 0,
                    "nonbenign_watchdog_incident_count": 0,
                }
            ),
            encoding="utf-8",
        )
        component_args.extend(
            [f"--{name}-terminal-evidence", str(evidence), f"--{name}-validation-qa", str(qa)]
        )
    output_evidence = tmp_path / "composite_evidence.json"
    output_incidents = tmp_path / "composite_incidents.csv"
    progress = tmp_path / "progress.json"
    qa = tmp_path / "composite_qa.json"
    monkeypatch.setattr(
        "sys.argv",
        [
            "build_multi_region_composite_route_control.py",
            "--composite-manifest", str(manifest),
            "--composite-state", str(state),
            *component_args,
            "--output-evidence", str(output_evidence),
            "--output-incidents", str(output_incidents),
            "--progress-json", str(progress),
            "--qa-json", str(qa),
        ],
    )
    composite_control.main()
    payload = json.loads(output_evidence.read_text(encoding="utf-8"))
    assert payload["scheduler_total_items"] == 409
    assert [run["task_count"] for run in payload["contributing_runs"]] == [189, 22, 198]
    assert composite_terminal_control_issues(payload, 409) == []
    assert json.loads(qa.read_text(encoding="utf-8"))["status"] == "completed"
