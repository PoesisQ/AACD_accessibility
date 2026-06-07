from __future__ import annotations

import argparse
import sys
import tarfile
from pathlib import Path
from typing import List, Set


SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[0]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.mena_google_route_scheduler import (
    REGION_GROUP,
    TIME_DIFFERENCE_MD,
    build_tasks,
    load_time_difference_offsets,
    resolve_countries,
)


DEFAULT_OUTPUT = REPO_ROOT / "Pipeline_shared" / "logs" / "google_route_server_bundle.tar.gz"
DEFAULT_MANIFEST = REPO_ROOT / "Pipeline_shared" / "logs" / "google_route_server_bundle_manifest.txt"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Create a minimal tar.gz bundle for the MENA Google route scheduler server run.")
    parser.add_argument("--output-tar", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--manifest-txt", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--time-difference-md", type=Path, default=TIME_DIFFERENCE_MD)
    parser.add_argument("--countries", nargs="*", default=[])
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def gather_bundle_paths(args: argparse.Namespace) -> List[Path]:
    declared_offsets = load_time_difference_offsets(args.time_difference_md)
    countries = resolve_countries(args)
    tasks = build_tasks(countries, declared_offsets)

    paths: Set[Path] = set()
    support_files = [
        REPO_ROOT / "pyproject.toml",
        REPO_ROOT / ".python-version",
        REPO_ROOT / "uv.lock",
        SCRIPT_DIR / "crawler_common.py",
        SCRIPT_DIR / "google_api_keys.py",
        SCRIPT_DIR / "mena_google_route_time.py",
        SCRIPT_DIR / "mena_google_route_scheduler.py",
        SCRIPT_DIR / "server_templates" / "mena_google_route_scheduler.service",
        SCRIPT_DIR / "server_templates" / "google_distance_keys.env.example",
        REPO_ROOT / REGION_GROUP / "TimeDifference.md",
    ]
    for path in support_files:
        if path.exists():
            paths.add(path)

    for task in tasks:
        matching_csv = Path(task["matching_csv"])
        if matching_csv.exists():
            paths.add(matching_csv)
        route_dir = matching_csv.parents[1] / "RouteCal"
        if route_dir.exists():
            for child in route_dir.rglob("*"):
                if child.is_file():
                    paths.add(child)

    return sorted(paths, key=lambda item: repo_rel(item))


def main() -> None:
    args = parse_args()
    bundle_paths = gather_bundle_paths(args)
    args.output_tar.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(args.output_tar, "w:gz") as archive:
        for path in bundle_paths:
            archive.add(path, arcname=repo_rel(path))

    manifest_lines = [repo_rel(path) for path in bundle_paths]
    args.manifest_txt.parent.mkdir(parents=True, exist_ok=True)
    args.manifest_txt.write_text("\n".join(manifest_lines) + "\n", encoding="utf-8")
    print(f"bundle_files={len(bundle_paths)}")
    print(args.output_tar.as_posix())


if __name__ == "__main__":
    main()
