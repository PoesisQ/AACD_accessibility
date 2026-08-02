from __future__ import annotations

import json
import os
import time

from pipeline_shared.postprocess_multi_region_route_results import completed_phase_is_current


def test_completed_phase_resume_requires_clean_exact_current_evidence(tmp_path):
    manifest = tmp_path / "manifest.csv"
    progress = tmp_path / "phase.progress.json"
    qa = tmp_path / "phase.qa.json"
    manifest.write_text("task_key\na\n", encoding="utf-8-sig")
    progress.write_text(json.dumps({"status": "completed"}), encoding="utf-8")
    qa.write_text(json.dumps({"error_count": 0, "input_row_count": 1, "output_row_count": 1}), encoding="utf-8")
    assert completed_phase_is_current(
        progress_path=progress,
        qa_path=qa,
        input_manifest=manifest,
        expected_tasks=1,
    )
    now = time.time()
    os.utime(manifest, (now + 10, now + 10))
    assert not completed_phase_is_current(
        progress_path=progress,
        qa_path=qa,
        input_manifest=manifest,
        expected_tasks=1,
    )


def test_completed_phase_resume_rejects_failed_progress(tmp_path):
    manifest = tmp_path / "manifest.csv"
    progress = tmp_path / "phase.progress.json"
    qa = tmp_path / "phase.qa.json"
    manifest.write_text("task_key\na\n", encoding="utf-8-sig")
    progress.write_text(json.dumps({"status": "failed"}), encoding="utf-8")
    qa.write_text(json.dumps({"error_count": 0, "input_row_count": 1, "output_row_count": 1}), encoding="utf-8")
    assert not completed_phase_is_current(
        progress_path=progress,
        qa_path=qa,
        input_manifest=manifest,
        expected_tasks=1,
    )


def test_completed_phase_resume_rejects_newer_code_dependency(tmp_path):
    manifest = tmp_path / "manifest.csv"
    progress = tmp_path / "phase.progress.json"
    qa = tmp_path / "phase.qa.json"
    dependency = tmp_path / "phase_implementation.py"
    manifest.write_text("task_key\na\n", encoding="utf-8-sig")
    dependency.write_text("VERSION = 1\n", encoding="utf-8")
    progress.write_text(json.dumps({"status": "completed"}), encoding="utf-8")
    qa.write_text(
        json.dumps(
            {"error_count": 0, "input_row_count": 1, "output_row_count": 1}
        ),
        encoding="utf-8",
    )
    now = time.time()
    os.utime(dependency, (now + 10, now + 10))

    assert not completed_phase_is_current(
        progress_path=progress,
        qa_path=qa,
        input_manifest=manifest,
        expected_tasks=1,
        dependency_paths=(dependency,),
    )
