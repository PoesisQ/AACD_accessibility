from __future__ import annotations

import argparse
import csv
import hashlib
import json
import subprocess
import sys
from pathlib import Path
from typing import Dict, List, Sequence


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc
from pipeline_shared.google_api_keys import load_google_key_pool


REGION_GROUP = "Latin_America"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-matching-route-scheduler.md"
AUTOMATION_ROOT = REPO_ROOT / REGION_GROUP / "RouteAutomation"
DEPLOY_ROOT = AUTOMATION_ROOT / "deploy"
ARCHIVE = DEPLOY_ROOT / "latin_america_route_server_bundle.tar.gz"
BUNDLE_QA = DEPLOY_ROOT / "latin_america_route_server_bundle.qa.json"
TASK_MANIFEST = AUTOMATION_ROOT / "latin_america_route_task_manifest.csv"
DEPLOY_QA = DEPLOY_ROOT / "latin_america_route_server_deploy.qa.json"
SERVER_PROBE_ROOT = DEPLOY_ROOT / "server_probe"
SERVICE_NAME = "latin-america-google-route-scheduler.service"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Deploy the secret-free Latin America route bundle and private distance-key pool."
    )
    parser.add_argument("--host", default="8.216.49.217")
    parser.add_argument("--user", default="root")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument(
        "--identity-file",
        type=Path,
        default=Path(r"C:\Users\y_mai\.ssh\tryout101.pem"),
    )
    parser.add_argument("--remote-root", default="/root/AAACDEIM")
    parser.add_argument("--region-group", default=REGION_GROUP)
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    parser.add_argument(
        "--automation-relative",
        default="Latin_America/RouteAutomation",
        help="Repository-relative root for scheduler/probe evidence.",
    )
    parser.add_argument("--service-name", default=SERVICE_NAME)
    parser.add_argument("--task-manifest", type=Path, default=TASK_MANIFEST)
    parser.add_argument("--archive", type=Path, default=ARCHIVE)
    parser.add_argument("--bundle-qa", type=Path, default=BUNDLE_QA)
    parser.add_argument("--deploy-qa", type=Path, default=DEPLOY_QA)
    parser.add_argument("--server-probe-root", type=Path, default=SERVER_PROBE_ROOT)
    parser.add_argument("--scheduler-run-label", default="")
    parser.add_argument("--active-key-count", type=int, default=4)
    parser.add_argument(
        "--max-workers",
        type=int,
        default=0,
        help="Scheduler worker count; zero uses the active-key count.",
    )
    parser.add_argument("--exclude-distance-aliases", nargs="*", default=[])
    parser.add_argument("--use-general-fallback", action="store_true")
    parser.add_argument("--run-paid-probes", action="store_true")
    parser.add_argument("--enable-service", action="store_true")
    parser.add_argument("--skip-bundle-build", action="store_true")
    return parser.parse_args()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def run(command: Sequence[str], *, input_text: str | None = None, capture: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        list(command),
        input=input_text,
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=capture,
        check=False,
    )
    if result.returncode != 0:
        safe_stderr = (result.stderr or "").strip()
        safe_stdout = (result.stdout or "").strip()
        raise RuntimeError(
            f"Command failed with exit code {result.returncode}: "
            f"stdout={safe_stdout[-2000:]}, stderr={safe_stderr[-2000:]}"
        )
    return result


def ssh_base(args: argparse.Namespace) -> List[str]:
    return [
        "ssh",
        "-i",
        str(args.identity_file),
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=accept-new",
        "-p",
        str(args.port),
        f"{args.user}@{args.host}",
    ]


def scp_base(args: argparse.Namespace) -> List[str]:
    return [
        "scp",
        "-i",
        str(args.identity_file),
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=accept-new",
        "-P",
        str(args.port),
    ]


def remote(args: argparse.Namespace, command: str, *, input_text: str | None = None) -> str:
    result = run(ssh_base(args) + [command], input_text=input_text)
    return (result.stdout or "").strip()


def load_probe_task(task_manifest: Path) -> Dict[str, str]:
    with task_manifest.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    for row in rows:
        if int(row.get("candidate_rows", 0)) == int(row.get("origin_rows", 0)) * 2:
            return row
    raise KeyError("No two-candidate paid-probe task exists in the selected manifest.")


def private_env_text(active: Sequence[str], reserve: Sequence[str]) -> str:
    if any("\n" in value or "\r" in value for value in [*active, *reserve]):
        raise ValueError("Unexpected newline in Google key value.")
    return (
        f"GOOGLE_DISTANCE_API_KEYS={','.join(active)}\n"
        f"GOOGLE_DISTANCE_API_RESERVE_KEYS={','.join(reserve)}\n"
        "GOOGLE_DISTANCE_KEY_RESERVE_COUNT=0\n"
    )


def scheduler_readiness_code() -> str:
    return (
        "import csv,json,os,sys;"
        "p,s,c,n=sys.argv[1],sys.argv[2],float(sys.argv[3]),int(sys.argv[4]);"
        "d=json.load(open(p,encoding='utf-8'));"
        "r=list(csv.DictReader(open(s,encoding='utf-8-sig')));"
        "print('ready' if os.path.getmtime(p)>=c and os.path.getmtime(s)>=c "
        "and d.get('status') in ('running','completed') and len(r)==n else 'wait')"
    )


def write_remote_private_env(
    args: argparse.Namespace,
    active: Sequence[str],
    reserve: Sequence[str],
) -> None:
    remote(
        args,
        (
            f"set -eu; umask 077; mkdir -p '{args.remote_root}/private'; "
            f"cat > '{args.remote_root}/private/google_distance_keys.env'; "
            f"chmod 600 '{args.remote_root}/private/google_distance_keys.env'"
        ),
        input_text=private_env_text(active, reserve),
    )


def pull_one(
    args: argparse.Namespace,
    remote_relative: str,
    local_path: Path,
) -> None:
    local_path.parent.mkdir(parents=True, exist_ok=True)
    source = f"{args.user}@{args.host}:{args.remote_root}/{remote_relative}"
    run(scp_base(args) + [source, str(local_path)])


def pull_probe_files(
    args: argparse.Namespace,
    paid_probe_completed: bool,
    scheduler_relatives: Sequence[str],
    probe_relatives: Sequence[str],
    automation_relative: str,
) -> None:
    args.server_probe_root.mkdir(parents=True, exist_ok=True)
    remote_files = [
        *scheduler_relatives,
    ]
    if paid_probe_completed:
        remote_files.extend(
            [
                f"{automation_relative}/google_distance_key_probe.csv",
                f"{automation_relative}/google_distance_key_probe.progress.json",
                f"{automation_relative}/google_distance_key_probe.qa.json",
                *probe_relatives,
            ]
        )
    for relative in remote_files:
        local_path = args.server_probe_root / Path(relative).name
        source = f"{args.user}@{args.host}:{args.remote_root}/{relative}"
        run(scp_base(args) + [source, str(local_path)])


def main() -> None:
    global REGION_GROUP, EXEC_PLAN_PATH, SERVICE_NAME
    args = parse_args()
    REGION_GROUP = str(args.region_group)
    EXEC_PLAN_PATH = str(args.exec_plan_path).replace("\\", "/")
    SERVICE_NAME = str(args.service_name)
    if args.enable_service and not args.run_paid_probes:
        raise ValueError("--enable-service requires --run-paid-probes in the same validated deployment.")
    if not args.identity_file.exists():
        raise FileNotFoundError(args.identity_file)
    max_workers = args.max_workers or args.active_key_count
    if max_workers < 1 or max_workers > args.active_key_count:
        raise ValueError("--max-workers must be positive and cannot exceed --active-key-count")
    if args.scheduler_run_label:
        if Path(args.scheduler_run_label).name != args.scheduler_run_label or args.scheduler_run_label in {".", ".."}:
            raise ValueError(f"Unsafe scheduler run label: {args.scheduler_run_label!r}")
        scheduler_prefix = args.scheduler_run_label
    else:
        scheduler_prefix = "latin_america_google_route_scheduler"
    scheduler_base = args.automation_relative.strip("/")
    watchdog_service = SERVICE_NAME.replace(".service", "-watchdog.service")
    watchdog_timer = watchdog_service.replace(".service", ".timer")
    scheduler_state_relative = f"{scheduler_base}/{scheduler_prefix}_state.csv"
    scheduler_progress_relative = f"{scheduler_base}/{scheduler_prefix}.progress.json"
    scheduler_qa_relative = f"{scheduler_base}/{scheduler_prefix}.qa.json"
    scheduler_relatives = [
        scheduler_state_relative,
        scheduler_progress_relative,
        scheduler_qa_relative,
        f"{scheduler_base}/multi_region_route_window_timeline.csv",
        f"{scheduler_base}/multi_region_route_window_audit.progress.json",
        f"{scheduler_base}/multi_region_route_window_audit.qa.json",
    ]
    task_manifest_relative = str(args.task_manifest.resolve().relative_to(REPO_ROOT.resolve())).replace("\\", "/")
    if not args.skip_bundle_build:
        run(
            [
                "uv",
                "run",
                "python",
                str(REPO_ROOT / "pipeline_shared" / "build_latin_america_route_server_bundle.py"),
                "--task-manifest",
                str(args.task_manifest),
                "--archive",
                str(args.archive),
                "--qa-json",
                str(args.bundle_qa),
                "--inventory-csv",
                str(args.archive.with_name(f"{args.archive.stem}_inventory.csv")),
                "--progress-json",
                str(args.archive.with_name(f"{args.archive.stem}.progress.json")),
                "--region-group",
                REGION_GROUP,
                "--exec-plan-path",
                EXEC_PLAN_PATH,
            ]
        )
    if not args.archive.exists() or not args.bundle_qa.exists():
        raise FileNotFoundError("Bundle archive or QA is missing.")
    bundle_qa = json.loads(args.bundle_qa.read_text(encoding="utf-8"))
    archive_sha = sha256_file(args.archive)
    if bundle_qa.get("archive_sha256") != archive_sha or bundle_qa.get("status") != "completed":
        raise RuntimeError("Bundle QA/hash check failed before deployment.")

    distance_pool = load_google_key_pool("distance", api_md_path=REPO_ROOT / "API.md")
    excluded_aliases = {item.strip() for item in args.exclude_distance_aliases if item.strip()}
    candidate_keys = [
        key
        for key in list(distance_pool["all_keys"])
        if distance_pool["alias_map"].get(key, "") not in excluded_aliases
    ]
    candidate_sources = ["distance"] * len(candidate_keys)
    if args.use_general_fallback:
        general_pool = load_google_key_pool("general", api_md_path=REPO_ROOT / "API.md")
        for key in list(general_pool["all_keys"]):
            if key not in candidate_keys:
                candidate_keys.append(key)
                candidate_sources.append("general_fallback")
    if len(candidate_keys) <= args.active_key_count:
        raise RuntimeError(
            f"Need more than {args.active_key_count} candidate keys so at least one remains in reserve."
        )
    active = candidate_keys[: args.active_key_count]
    reserve = candidate_keys[args.active_key_count :]
    active_sources = candidate_sources[: args.active_key_count]
    reserve_sources = candidate_sources[args.active_key_count :]

    with args.task_manifest.open("r", encoding="utf-8-sig", newline="") as handle:
        selected_tasks = list(csv.DictReader(handle))
    if not selected_tasks:
        raise RuntimeError("Selected deployment task manifest is empty.")
    remote_archive = f"/root/{args.archive.name}"
    run(scp_base(args) + [str(args.archive), f"{args.user}@{args.host}:{remote_archive}"])
    remote(
        args,
        f"systemctl stop {watchdog_timer} {SERVICE_NAME} 2>/dev/null || true",
    )
    remote(
        args,
        (
            f"set -eu; mkdir -p '{args.remote_root}'; "
            f"actual=$(sha256sum '{remote_archive}' | awk '{{print $1}}'); "
            f"test \"$actual\" = '{archive_sha}'; "
            f"tar -xzf '{remote_archive}' -C '{args.remote_root}'; "
            f"rm -f '{remote_archive}'"
        ),
    )
    write_remote_private_env(args, active, reserve)
    service_text = (
        "[Unit]\n"
        "Description=AAACDEIM manifest-driven timezone-aware Google route scheduler\n"
        "Wants=network-online.target\n"
        "After=network-online.target\n\n"
        "[Service]\n"
        "Type=simple\n"
        "User=root\n"
        f"WorkingDirectory={args.remote_root}\n"
        f"Environment=PYTHONPATH={args.remote_root}\n"
        f"EnvironmentFile={args.remote_root}/private/google_distance_keys.env\n"
        f"ExecStart={args.remote_root}/.venv/bin/python {args.remote_root}/pipeline_shared/latin_america_google_route_scheduler.py "
        f"--task-manifest {args.remote_root}/{task_manifest_relative} --max-workers {max_workers} --poll-sec 60 "
        f"--progress-json {args.remote_root}/{scheduler_progress_relative} "
        f"--qa-json {args.remote_root}/{scheduler_qa_relative} "
        f"--state-manifest-csv {args.remote_root}/{scheduler_state_relative} "
        f"--region-group {REGION_GROUP} --exec-plan-path {EXEC_PLAN_PATH} "
        f"--task-script {args.remote_root}/pipeline_shared/latin_america_google_route_time.py "
        "--min-launch-window-sec 1800\n"
        "Restart=on-failure\n"
        "RestartSec=15\n"
        "TimeoutStopSec=40\n"
        "KillMode=control-group\n"
        "UMask=0077\n\n"
        "[Install]\n"
        "WantedBy=multi-user.target\n"
    )
    remote(
        args,
        f"set -eu; umask 022; cat > /etc/systemd/system/{SERVICE_NAME}; systemctl daemon-reload",
        input_text=service_text,
    )
    watchdog_text = (
        "[Unit]\n"
        "Description=AAACDEIM route scheduler application watchdog\n"
        f"After={SERVICE_NAME}\n\n"
        "[Service]\n"
        "Type=oneshot\n"
        "User=root\n"
        f"WorkingDirectory={args.remote_root}\n"
        f"Environment=PYTHONPATH={args.remote_root}\n"
        f"ExecStart={args.remote_root}/.venv/bin/python "
        f"{args.remote_root}/pipeline_shared/multi_region_route_watchdog.py "
        f"--task-manifest {args.remote_root}/{task_manifest_relative} "
        f"--scheduler-progress {args.remote_root}/{scheduler_progress_relative} "
        f"--state-manifest {args.remote_root}/{scheduler_state_relative} "
        f"--progress-json {args.remote_root}/{scheduler_base}/multi_region_route_watchdog.progress.json "
        f"--qa-json {args.remote_root}/{scheduler_base}/multi_region_route_watchdog.qa.json "
        f"--incidents-csv {args.remote_root}/{scheduler_base}/multi_region_route_watchdog_incidents.csv "
        f"--minimum-free-bytes 2147483648 --restart-service {SERVICE_NAME}\n"
        "UMask=0077\n"
    )
    timer_text = (
        "[Unit]\n"
        "Description=Run AAACDEIM route scheduler watchdog every three minutes\n\n"
        "[Timer]\n"
        "OnBootSec=3min\n"
        "OnUnitActiveSec=3min\n"
        "AccuracySec=15s\n"
        "Persistent=true\n"
        f"Unit={watchdog_service}\n\n"
        "[Install]\n"
        "WantedBy=timers.target\n"
    )
    remote(
        args,
        f"set -eu; umask 022; cat > /etc/systemd/system/{watchdog_service}",
        input_text=watchdog_text,
    )
    remote(
        args,
        (
            f"set -eu; umask 022; cat > /etc/systemd/system/{watchdog_timer}; "
            "systemctl daemon-reload"
        ),
        input_text=timer_text,
    )
    remote(
        args,
        (
            "set -eu; "
            "if ! command -v uv >/dev/null 2>&1; then "
            "curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin sh; "
            "fi; "
            f"cd '{args.remote_root}'; "
            f"export PYTHONPATH='{args.remote_root}'; "
            "uv sync --locked --no-dev; "
            "test \"$(.venv/bin/python -c 'import sys; print(f\"{sys.version_info.major}.{sys.version_info.minor}\")')\" = '3.9'; "
            f".venv/bin/python pipeline_shared/audit_multi_region_route_windows.py "
            f"--task-manifest '{args.remote_root}/{task_manifest_relative}' "
            f"--timeline-csv '{args.remote_root}/{scheduler_base}/multi_region_route_window_timeline.csv' "
            f"--progress-json '{args.remote_root}/{scheduler_base}/multi_region_route_window_audit.progress.json' "
            f"--qa-json '{args.remote_root}/{scheduler_base}/multi_region_route_window_audit.qa.json'; "
            f"set -a; . '{args.remote_root}/private/google_distance_keys.env'; set +a; "
            f".venv/bin/python pipeline_shared/latin_america_google_route_scheduler.py "
            f"--task-manifest '{args.remote_root}/{task_manifest_relative}' "
            f"--progress-json '{args.remote_root}/{scheduler_progress_relative}' "
            f"--qa-json '{args.remote_root}/{scheduler_qa_relative}' "
            f"--state-manifest-csv '{args.remote_root}/{scheduler_state_relative}' "
            f"--max-workers {max_workers} --once --no-launch "
            f"--region-group '{REGION_GROUP}' --exec-plan-path '{EXEC_PLAN_PATH}' "
            f"--task-script '{args.remote_root}/pipeline_shared/latin_america_google_route_time.py' "
            "--min-launch-window-sec 1800"
        ),
    )

    paid_probe_completed = False
    probe_relatives: List[str] = []
    if args.run_paid_probes:
        probe_task = load_probe_task(args.task_manifest)
        probe_slug = probe_task["task_key"].lower()
        probes_root = f"{args.remote_root}/{scheduler_base}/probes"
        candidate_probe_command = (
            "set -eu; "
            f"cd '{args.remote_root}'; "
            f"export PYTHONPATH='{args.remote_root}'; "
            f"set -a; . '{args.remote_root}/private/google_distance_keys.env'; set +a; "
            ".venv/bin/python pipeline_shared/probe_google_distance_pool.py "
            f"--task-manifest '{args.remote_root}/{task_manifest_relative}' "
            f"--results-csv '{args.remote_root}/{scheduler_base}/google_distance_key_probe.csv' "
            f"--progress-json '{args.remote_root}/{scheduler_base}/google_distance_key_probe.progress.json' "
            f"--qa-json '{args.remote_root}/{scheduler_base}/google_distance_key_probe.qa.json' "
            f"--region-group '{REGION_GROUP}' --exec-plan-path '{EXEC_PLAN_PATH}'"
        )
        candidate_probe_result = subprocess.run(
            ssh_base(args) + [candidate_probe_command],
            text=True,
            encoding="utf-8",
            errors="replace",
            capture_output=True,
            check=False,
        )
        candidate_probe_local = args.server_probe_root / "google_distance_key_candidate_probe.csv"
        pull_one(
            args,
            f"{scheduler_base}/google_distance_key_probe.csv",
            candidate_probe_local,
        )
        with candidate_probe_local.open("r", encoding="utf-8-sig", newline="") as handle:
            candidate_probe_rows = list(csv.DictReader(handle))
        usable_indices = [
            index
            for index, row in enumerate(candidate_probe_rows)
            if str(row.get("usable", "")).strip().lower() == "true"
        ]
        if len(candidate_probe_rows) != len(candidate_keys):
            raise RuntimeError("Candidate key probe row count does not match the private candidate pool.")
        if len(usable_indices) <= args.active_key_count:
            raise RuntimeError(
                f"Candidate key probe left only {len(usable_indices)} usable keys; "
                f"{args.active_key_count} active plus at least one reserve are required. "
                f"probe_exit={candidate_probe_result.returncode}"
            )
        usable_keys = [candidate_keys[index] for index in usable_indices]
        usable_sources = [candidate_sources[index] for index in usable_indices]
        active = usable_keys[: args.active_key_count]
        reserve = usable_keys[args.active_key_count :]
        active_sources = usable_sources[: args.active_key_count]
        reserve_sources = usable_sources[args.active_key_count :]
        write_remote_private_env(args, active, reserve)
        probe_relatives = [
            f"{scheduler_base}/probes/{probe_slug}_10_all.csv",
            f"{scheduler_base}/probes/{probe_slug}_10_best.csv",
            f"{scheduler_base}/probes/{probe_slug}_10.progress.json",
            f"{scheduler_base}/probes/{probe_slug}_10.qa.json",
        ]
        remote(
            args,
            (
                "set -eu; "
                f"cd '{args.remote_root}'; export PYTHONPATH='{args.remote_root}'; mkdir -p '{probes_root}'; "
                f"set -a; . '{args.remote_root}/private/google_distance_keys.env'; set +a; "
                ".venv/bin/python pipeline_shared/probe_google_distance_pool.py "
                f"--task-manifest '{args.remote_root}/{task_manifest_relative}' "
                f"--results-csv '{args.remote_root}/{scheduler_base}/google_distance_key_probe.csv' "
                f"--progress-json '{args.remote_root}/{scheduler_base}/google_distance_key_probe.progress.json' "
                f"--qa-json '{args.remote_root}/{scheduler_base}/google_distance_key_probe.qa.json' "
                f"--region-group '{REGION_GROUP}' --exec-plan-path '{EXEC_PLAN_PATH}'; "
                ".venv/bin/python pipeline_shared/latin_america_google_route_time.py "
                f"--matching-csv '{args.remote_root}/{probe_task['matching_csv']}' "
                f"--expected-matching-sha256 '{probe_task['matching_sha256']}' "
                f"--output-all-csv '{probes_root}/{probe_slug}_10_all.csv' "
                f"--output-best-csv '{probes_root}/{probe_slug}_10_best.csv' "
                f"--progress-json '{probes_root}/{probe_slug}_10.progress.json' "
                f"--qa-json '{probes_root}/{probe_slug}_10.qa.json' "
                f"--dry-run-origins 10 --pause-sec 0.10 --region-group '{REGION_GROUP}' "
                f"--exec-plan-path '{EXEC_PLAN_PATH}'"
            ),
        )
        paid_probe_completed = True
        remote(
            args,
            (
                "set -eu; "
                f"test \"$(python3 -c \"import json; print(json.load(open('{args.remote_root}/{scheduler_base}/google_distance_key_probe.qa.json'))['status'])\")\" = completed; "
                f"test \"$(python3 -c \"import json; print(json.load(open('{probes_root}/{probe_slug}_10.qa.json'))['status'])\")\" = completed; "
                f"test \"$(python3 -c \"import csv; print(sum(1 for _ in csv.DictReader(open('{probes_root}/{probe_slug}_10_all.csv', encoding='utf-8-sig'))))\")\" = 20; "
                f"test \"$(python3 -c \"import csv; print(sum(1 for _ in csv.DictReader(open('{probes_root}/{probe_slug}_10_best.csv', encoding='utf-8-sig'))))\")\" = 10"
            ),
        )

    service_enabled = False
    if args.enable_service:
        prelaunch_dir = f"{args.remote_root}/{scheduler_base}/prelaunch_scheduler_preflight"
        runtime_progress = f"{args.remote_root}/{scheduler_progress_relative}"
        runtime_qa = f"{args.remote_root}/{scheduler_qa_relative}"
        runtime_state = f"{args.remote_root}/{scheduler_state_relative}"
        watchdog_progress = (
            f"{args.remote_root}/{scheduler_base}/multi_region_route_watchdog.progress.json"
        )
        watchdog_qa = (
            f"{args.remote_root}/{scheduler_base}/multi_region_route_watchdog.qa.json"
        )
        readiness_code = scheduler_readiness_code()
        remote(
            args,
            (
                "set -eu; "
                f"mkdir -p '{prelaunch_dir}'; "
                f"for f in '{runtime_progress}' '{runtime_qa}' '{runtime_state}' "
                f"'{watchdog_progress}' '{watchdog_qa}'; do "
                f"test ! -f \"$f\" || cp -p \"$f\" '{prelaunch_dir}/'; done; "
                f"rm -f -- '{runtime_progress}' '{runtime_qa}' '{runtime_state}' "
                f"'{watchdog_progress}' '{watchdog_qa}'; "
                f"systemctl enable {SERVICE_NAME} {watchdog_timer}; "
                "cutoff=$(date +%s); "
                f"systemctl restart {SERVICE_NAME}; "
                "fresh=0; "
                "for i in $(seq 1 45); do "
                f"if test -s '{runtime_progress}' && test -s '{runtime_state}' "
                f"&& test \"$(python3 -c {json.dumps(readiness_code)} "
                f"'{runtime_progress}' '{runtime_state}' \"$cutoff\" "
                f"'{len(selected_tasks)}')\" = ready; "
                "then fresh=1; break; fi; sleep 2; done; "
                "test \"$fresh\" = 1; "
                f"systemctl start {watchdog_timer}; "
                f"systemctl is-active {SERVICE_NAME}; "
                f"systemctl is-active {watchdog_timer}"
            ),
        )
        service_enabled = True

    pull_probe_files(
        args,
        paid_probe_completed,
        scheduler_relatives,
        probe_relatives,
        scheduler_base,
    )
    remote_evidence = remote(
        args,
        (
            f"set -eu; cd '{args.remote_root}'; "
            "printf 'python='; .venv/bin/python --version 2>&1; "
            "printf 'env_mode='; stat -c %a private/google_distance_keys.env; "
            f"printf 'service_enabled='; systemctl is-enabled {SERVICE_NAME} 2>/dev/null || true; "
            f"printf 'service_active='; systemctl is-active {SERVICE_NAME} 2>/dev/null || true; "
            f"printf 'task_count='; python3 -c \"import csv; print(sum(1 for _ in csv.DictReader(open('{task_manifest_relative}', encoding='utf-8-sig'))))\""
        ),
    )
    qa_payload = {
        "schema_version": "1.0",
        "task_id": f"route_server_deploy_{timestamp_utc().replace(':', '-')}",
        "stage": "route_server_deploy",
        "country_code": "MULTI",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "input_files": [
            str(args.archive.resolve().relative_to(REPO_ROOT.resolve())).replace("\\", "/"),
            str(args.task_manifest.resolve().relative_to(REPO_ROOT.resolve())).replace("\\", "/"),
        ],
        "output_files": [
            str(args.server_probe_root.resolve().relative_to(REPO_ROOT.resolve())).replace("\\", "/")
        ],
        "input_row_count": len(selected_tasks),
        "output_row_count": len(selected_tasks),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "server_host": args.host,
        "remote_root": args.remote_root,
        "archive_sha256": archive_sha,
        "configured_active_key_count": len(active),
        "configured_reserve_key_count": len(reserve),
        "max_workers": max_workers,
        "excluded_distance_key_aliases": sorted(excluded_aliases),
        "active_distance_section_key_count": sum(1 for source in active_sources if source == "distance"),
        "active_general_fallback_key_count": sum(1 for source in active_sources if source == "general_fallback"),
        "reserve_distance_section_key_count": sum(1 for source in reserve_sources if source == "distance"),
        "reserve_general_fallback_key_count": sum(1 for source in reserve_sources if source == "general_fallback"),
        "paid_probe_completed": paid_probe_completed,
        "service_enabled": service_enabled,
        "watchdog_service": watchdog_service,
        "watchdog_timer": watchdog_timer,
        "prelaunch_runtime_state_cleared": service_enabled,
        "fresh_scheduler_heartbeat_gate_passed_before_watchdog": service_enabled,
        "prelaunch_scheduler_evidence_dir": (
            prelaunch_dir if service_enabled else ""
        ),
        "scheduler_run_label": args.scheduler_run_label,
        "scheduler_progress_json": scheduler_progress_relative,
        "scheduler_qa_json": scheduler_qa_relative,
        "scheduler_state_manifest_csv": scheduler_state_relative,
        "remote_evidence": remote_evidence.splitlines(),
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "Private keys were sent only over SSH standard input to a mode-0600 env file.",
            "No raw key value was placed in the bundle, a process argument, command log, QA, or summary.",
            "The service can be enabled only in the same invocation that successfully completes all-key and 10-origin paid probes.",
            "No-launch scheduler state is copied to a prelaunch evidence directory and removed from the live paths before service start; the watchdog timer starts only after a fresh exact-manifest-row-count scheduler heartbeat/state gate passes.",
        ],
    }
    atomic_write_json(args.deploy_qa, qa_payload)
    print(
        json.dumps(
            {
                "status": "completed",
                "archive_sha256": archive_sha,
                "active_key_count": len(active),
                "reserve_key_count": len(reserve),
                "paid_probe_completed": paid_probe_completed,
                "service_enabled": service_enabled,
            },
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()
