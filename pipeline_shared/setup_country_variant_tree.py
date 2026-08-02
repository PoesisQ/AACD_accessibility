from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path
from typing import List


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


STATION_TYPES = ("PTR", "EV", "CNG", "HYD")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Create a variant country tree by copying station-input folders and map data into a dedicated subdirectory.")
    parser.add_argument("--region-group", default="MiddleEast_NorthAfrica")
    parser.add_argument("--country-code", required=True)
    parser.add_argument("--variant-subdir", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def copy_tree(src: Path, dst: Path, copied: List[str], overwrite: bool) -> None:
    if not src.exists():
        return
    if dst.exists():
        if not overwrite:
            return
        shutil.rmtree(dst)
    shutil.copytree(src, dst)
    copied.append(str(dst))


def main() -> None:
    args = parse_args()
    country_code = args.country_code.strip().upper()
    variant_subdir = args.variant_subdir.strip().strip("/\\")
    if not variant_subdir:
        raise ValueError("variant-subdir cannot be empty")
    country_root = REPO_ROOT / args.region_group / country_code
    if not country_root.exists():
        raise FileNotFoundError(f"Country root does not exist: {country_root}")
    variant_root = country_root / variant_subdir
    variant_root.mkdir(parents=True, exist_ok=True)

    copied: List[str] = []
    copy_tree(country_root / "MapData", variant_root / "MapData", copied, args.overwrite)
    for station_type in STATION_TYPES:
        copy_tree(country_root / station_type / "Stations", variant_root / station_type / "Stations", copied, args.overwrite)
        for subdir_name in ("Matching", "RouteCal"):
            target = variant_root / station_type / subdir_name
            if target.exists() and args.overwrite:
                shutil.rmtree(target)
            target.mkdir(parents=True, exist_ok=True)
    (variant_root / "Shared_SimPoints").mkdir(parents=True, exist_ok=True)
    print(f"Prepared variant root: {variant_root}")
    for item in copied:
        print(item)


if __name__ == "__main__":
    main()
