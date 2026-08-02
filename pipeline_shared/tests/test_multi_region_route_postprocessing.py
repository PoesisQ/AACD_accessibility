from __future__ import annotations

import argparse
import csv
import io
import tarfile
from pathlib import Path

import pytest

from pipeline_shared.postprocess_multi_region_route_results import (
    REGION_ORDER,
    prepare_manifests,
)
from pipeline_shared.build_multi_region_composite_route_state import (
    terminal_state_check,
)
from pipeline_shared.pull_multi_region_route_results import safe_members
from pipeline_shared.validate_multi_region_route_results import (
    choose_expected_best,
    int_field,
)


REPO_ROOT = Path(__file__).resolve().parents[2]
TASK_MANIFEST = (
    REPO_ROOT
    / "pipeline_shared/route_automation/multi_region_20260730/"
    "multi_region_route_task_manifest.csv"
)


def load_rows(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def test_terminal_scope_splits_into_nine_exact_region_manifests(
    tmp_path: Path,
) -> None:
    tasks = load_rows(TASK_MANIFEST)
    state_path = tmp_path / "scheduler_state.csv"
    state_fields = [
        "task_key",
        "route_status",
        "completion_detail",
        "processed_candidate_rows",
        "success_candidate_rows",
        "failure_candidate_rows",
        "total_candidate_rows",
    ]
    with state_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=state_fields)
        writer.writeheader()
        for row in tasks:
            writer.writerow(
                {
                    "task_key": row["task_key"],
                    "route_status": "completed",
                    "completion_detail": "fixture",
                    "processed_candidate_rows": row["candidate_rows"],
                    "success_candidate_rows": row["candidate_rows"],
                    "failure_candidate_rows": 0,
                    "total_candidate_rows": row["candidate_rows"],
                }
            )
    args = argparse.Namespace(
        task_manifest=TASK_MANIFEST,
        scheduler_state=state_path,
        postprocess_root=tmp_path / "postprocessing",
    )
    outputs = prepare_manifests(args=args)
    assert tuple(outputs) == REGION_ORDER
    split_rows = [row for path in outputs.values() for row in load_rows(path)]
    assert len(split_rows) == 409
    assert len({row["task_key"] for row in split_rows}) == 409
    assert not ({row["country_code"] for row in split_rows} & {"USA", "PRK"})
    assert all(row["route_status"] == "completed" for row in split_rows)


def test_best_selection_prefers_fastest_success_then_rank() -> None:
    rows = [
        {
            "query_status": "ROUTE_ERROR: ZERO_RESULTS",
            "driving_time_sec": "",
            "candidate_rank": "1",
        },
        {
            "query_status": "SUCCESS",
            "driving_time_sec": "120",
            "candidate_rank": "2",
        },
    ]
    assert choose_expected_best(rows) is rows[1]
    tied = [
        {
            "query_status": "SUCCESS",
            "driving_time_sec": "60",
            "candidate_rank": "2",
        },
        {
            "query_status": "SUCCESS",
            "driving_time_sec": "60",
            "candidate_rank": "1",
        },
    ]
    assert choose_expected_best(tied) is tied[1]


def test_integer_qa_fields_preserve_legitimate_zero_counts() -> None:
    assert int_field({"failure_count": 0}, "failure_count") == 0
    assert int_field({"failure_count": "0"}, "failure_count") == 0
    assert int_field({"failure_count": ""}, "failure_count") == -1
    assert int_field({}, "failure_count") == -1


@pytest.mark.parametrize(
    ("success", "failure"),
    [("2", "0"), ("0", "2")],
)
def test_composite_state_accepts_legitimate_zero_candidate_counts(
    success: str, failure: str
) -> None:
    task = {
        "task_key": "TEST__AAA_PTR",
        "candidate_rows": "2",
        "matching_sha256": "abc",
        "matching_csv": "matching.csv",
        "route_all_csv": "all.csv",
        "route_best_csv": "best.csv",
        "route_progress_json": "progress.json",
        "route_qa_json": "qa.json",
    }
    state = {
        "task_key": task["task_key"],
        "route_status": "completed",
        "processed_candidate_rows": "2",
        "success_candidate_rows": success,
        "failure_candidate_rows": failure,
        "total_candidate_rows": "2",
        "matching_sha256": "abc",
        "current_matching_sha256": "abc",
        "matching_csv": "matching.csv",
        "route_all_csv": "all.csv",
        "route_best_csv": "best.csv",
        "route_progress_json": "progress.json",
        "route_qa_json": "qa.json",
    }
    terminal_state_check(task=task, state=state, source="fixture")


def test_transport_archive_rejects_path_traversal(tmp_path: Path) -> None:
    archive = tmp_path / "unsafe.tar.gz"
    payload = b"unsafe"
    with tarfile.open(archive, "w:gz") as tf:
        info = tarfile.TarInfo("../outside.txt")
        info.size = len(payload)
        tf.addfile(info, io.BytesIO(payload))
    with tarfile.open(archive, "r:gz") as tf:
        with pytest.raises(RuntimeError, match="Unsafe archive member path"):
            safe_members(tf)
