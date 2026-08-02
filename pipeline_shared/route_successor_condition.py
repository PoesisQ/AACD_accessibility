from __future__ import annotations

import argparse
import csv
import json
import subprocess
import sys
from pathlib import Path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Allow a successor route service only after an exact predecessor manifest is terminal."
    )
    parser.add_argument("--predecessor-manifest", type=Path, required=True)
    parser.add_argument("--predecessor-state", type=Path, required=True)
    parser.add_argument("--predecessor-progress", type=Path, required=True)
    parser.add_argument("--predecessor-qa", type=Path, required=True)
    parser.add_argument("--predecessor-service", required=True)
    parser.add_argument("--expected-task-count", type=int, required=True)
    parser.add_argument("--evidence-json", type=Path, required=True)
    parser.add_argument("--exec-plan-path", required=True)
    return parser.parse_args()


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def read_json(path: Path) -> dict[str, object]:
    return json.loads(path.read_text(encoding="utf-8"))


def service_state(name: str) -> str:
    result = subprocess.run(
        ["systemctl", "is-active", name],
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=False,
    )
    return (result.stdout or "").strip() or "unknown"


def write_evidence(path: Path, payload: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    temporary.replace(path)


def main() -> None:
    args = parse_args()
    problems: list[str] = []
    manifest_rows: list[dict[str, str]] = []
    state_rows: list[dict[str, str]] = []
    progress: dict[str, object] = {}
    qa: dict[str, object] = {}
    try:
        manifest_rows = read_csv(args.predecessor_manifest)
        state_rows = read_csv(args.predecessor_state)
        progress = read_json(args.predecessor_progress)
        qa = read_json(args.predecessor_qa)
    except Exception as exc:
        problems.append(f"predecessor_evidence_unreadable:{type(exc).__name__}")

    manifest_keys = {row.get("task_key", "") for row in manifest_rows}
    state_keys = {row.get("task_key", "") for row in state_rows}
    if len(manifest_rows) != args.expected_task_count:
        problems.append("manifest_task_count_mismatch")
    if len(state_rows) != args.expected_task_count:
        problems.append("state_task_count_mismatch")
    if manifest_keys != state_keys:
        problems.append("task_key_set_mismatch")
    noncompleted = sum(1 for row in state_rows if row.get("route_status") != "completed")
    if noncompleted:
        problems.append(f"noncompleted_tasks:{noncompleted}")
    if progress.get("status") != "completed":
        problems.append("scheduler_progress_not_completed")
    if qa.get("status") != "completed" or int(qa.get("error_count") or 0):
        problems.append("scheduler_qa_not_clean_completed")
    predecessor_service_state = service_state(args.predecessor_service)
    if predecessor_service_state != "inactive":
        problems.append(f"predecessor_service_{predecessor_service_state}")

    ready = not problems
    write_evidence(
        args.evidence_json,
        {
            "schema_version": "1.0",
            "stage": "route_successor_condition",
            "status": "completed" if ready else "running",
            "ready": ready,
            "predecessor_task_count": len(manifest_rows),
            "predecessor_state_row_count": len(state_rows),
            "predecessor_completed_task_count": len(state_rows) - noncompleted,
            "predecessor_service_state": predecessor_service_state,
            "problems": problems,
            "exec_plan_path": args.exec_plan_path,
        },
    )
    if not ready:
        print("successor_waiting:" + ",".join(problems))
        raise SystemExit(1)
    print("successor_ready")


if __name__ == "__main__":
    main()
