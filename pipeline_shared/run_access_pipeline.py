import argparse
import json
import math
import shutil
import subprocess
from pathlib import Path

import pandas as pd

SCRIPT_DIR = Path(__file__).resolve().parent
CONFIG_PATH = SCRIPT_DIR / "pipeline_dataset_config.json"
ROAD_CSV = Path(r"S:\AAACDEIM\road-network-size-by-country-2026.csv")
API_TXT = Path(r"S:\AAACDEIM\API.txt")
MASTER_PROGRESS_JSON = SCRIPT_DIR / "agent_pipeline_progress.json"
PYTHON_EXE = Path(r"C:\Users\y_mai\AppData\Local\Programs\Python\Python39\python.exe")
GOOGLE_PS = SCRIPT_DIR / "google_best_two_runner.ps1"
KAKAO_PS = SCRIPT_DIR / "kakao_best_two_runner.ps1"
SAMPLE_PY = SCRIPT_DIR / "sample_country_points.py"
NORMALIZE_PY = SCRIPT_DIR / "normalize_station_master.py"
MATCH_PY = SCRIPT_DIR / "match_nearest_two.py"

DEFAULT_ORDER = [
    "KOR_CNG",
    "KOR_EV",
    "KOR_HYD",
    "KOR_PTR",
    "JPN_CNG",
    "JPN_EV",
    "JPN_HYD",
    "JPN_PTR",
]


def write_json(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def load_all_config():
    return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))


def calculate_target_points(road_km):
    rough = road_km / 500.0
    return max(1000, int(math.ceil(rough / 1000.0) * 1000))


def load_road_map():
    df = pd.read_csv(ROAD_CSV)
    return {str(row["flagCode"]): float(row["RoadNetworkSizeTotalKm_2025"]) for _, row in df.dropna(subset=["flagCode"]).iterrows()}


def parse_api_keys():
    text = API_TXT.read_text(encoding="utf-8")
    lines = [line.strip() for line in text.splitlines()]
    google_distance = None
    kakao = None
    in_distance = False
    in_kakao = False
    for line in lines:
        if not line:
            continue
        if line.startswith("1.3.distance"):
            in_distance = True
            in_kakao = False
            continue
        if line.startswith("///2.Kakao"):
            in_kakao = True
            in_distance = False
            continue
        if line.startswith("///") or line.startswith("1.") or line.startswith("2.") or line.startswith("3."):
            if not line.startswith("1.3.distance") and not line.startswith("///2.Kakao"):
                in_distance = False
                in_kakao = False
        if in_distance and line.startswith("AIza") and google_distance is None:
            google_distance = line
        if in_kakao and kakao is None and not line.startswith("2."):
            kakao = line
    return google_distance, kakao


def run_subprocess(cmd, cwd=None):
    completed = subprocess.run(cmd, cwd=cwd, text=True, capture_output=True)
    if completed.returncode != 0:
        raise RuntimeError(
            f"Command failed: {' '.join(map(str, cmd))}\nSTDOUT:\n{completed.stdout}\nSTDERR:\n{completed.stderr}"
        )
    return completed


def ensure_country_points(country_key, country_cfg, road_km, master):
    shared_dir = Path(country_cfg["shared_dir"])
    shared_dir.mkdir(parents=True, exist_ok=True)
    target_points = calculate_target_points(road_km)
    points_csv = shared_dir / f"{country_cfg['point_prefix']}_{target_points}.csv"
    stats_csv = shared_dir / f"{country_cfg['point_prefix']}_{target_points}_stats.csv"
    progress_json = shared_dir / f"{country_cfg['point_prefix']}_{target_points}.progress.json"

    master.setdefault("countries", {})[country_key] = {
        "country_name": country_cfg["country_name"],
        "road_km": road_km,
        "target_points": target_points,
        "points_csv": str(points_csv),
        "stats_csv": str(stats_csv),
        "progress_json": str(progress_json),
        "pbf_path": country_cfg["pbf_path"],
    }
    write_json(MASTER_PROGRESS_JSON, master)

    pbf_path = Path(country_cfg["pbf_path"])
    if not pbf_path.exists():
        raise FileNotFoundError(f"Missing PBF for {country_key}: {pbf_path}")

    if points_csv.exists():
        try:
            existing = pd.read_csv(points_csv, low_memory=False)
            if len(existing) == target_points:
                return points_csv, stats_csv, progress_json, target_points
        except Exception:
            pass

    cmd = [
        str(PYTHON_EXE),
        str(SAMPLE_PY),
        "--country-name",
        country_cfg["country_name"],
        "--country-code",
        country_cfg["country_code"],
        "--road-km",
        str(road_km),
        "--pbf",
        str(pbf_path),
        "--output-csv",
        str(points_csv),
        "--stats-csv",
        str(stats_csv),
        "--progress-json",
        str(progress_json),
    ]
    run_subprocess(cmd)
    return points_csv, stats_csv, progress_json, target_points


def copy_points_to_dataset(points_csv, dataset_root):
    spots_dir = dataset_root / "Spots"
    spots_dir.mkdir(parents=True, exist_ok=True)
    dest = spots_dir / points_csv.name
    shutil.copy2(points_csv, dest)
    progress = {
        "stage": "completed",
        "status": "completed",
        "source_points_csv": str(points_csv),
        "copied_points_csv": str(dest),
    }
    progress_json = spots_dir / "points_copy.progress.json"
    write_json(progress_json, progress)
    return dest, progress_json


def normalize_dataset(dataset, master):
    dataset_root = Path(dataset["root_dir"])
    output_csv = dataset_root / "station_master_normalized.csv"
    progress_json = dataset_root / "station_master_normalized.progress.json"
    cmd = [
        str(PYTHON_EXE),
        str(NORMALIZE_PY),
        "--config",
        str(CONFIG_PATH),
        "--dataset-id",
        dataset["dataset_id"],
        "--output-csv",
        str(output_csv),
        "--progress-json",
        str(progress_json),
    ]
    run_subprocess(cmd)
    master["datasets"][dataset["dataset_id"]]["normalize_output_csv"] = str(output_csv)
    master["datasets"][dataset["dataset_id"]]["normalize_progress_json"] = str(progress_json)
    write_json(MASTER_PROGRESS_JSON, master)
    return output_csv, progress_json


def match_dataset(dataset, points_csv, station_csv, master):
    dataset_root = Path(dataset["root_dir"])
    matching_dir = dataset_root / "Matching"
    output_csv = matching_dir / f"nearest_{dataset['dataset_id'].lower()}_two.csv"
    progress_json = matching_dir / f"nearest_{dataset['dataset_id'].lower()}_two.progress.json"
    cmd = [
        str(PYTHON_EXE),
        str(MATCH_PY),
        "--dataset-id",
        dataset["dataset_id"],
        "--origins-csv",
        str(points_csv),
        "--stations-csv",
        str(station_csv),
        "--output-csv",
        str(output_csv),
        "--progress-json",
        str(progress_json),
    ]
    run_subprocess(cmd)
    master["datasets"][dataset["dataset_id"]]["matching_output_csv"] = str(output_csv)
    master["datasets"][dataset["dataset_id"]]["matching_progress_json"] = str(progress_json)
    write_json(MASTER_PROGRESS_JSON, master)
    return output_csv, progress_json


def route_dataset(dataset, matching_csv, google_key, kakao_key, master):
    dataset_root = Path(dataset["root_dir"])
    route_dir = dataset_root / "RouteCal"
    output_all_csv = route_dir / f"{dataset['dataset_id'].lower()}_with_time_all.csv"
    output_best_csv = route_dir / f"{dataset['dataset_id'].lower()}_best_time.csv"
    progress_json = route_dir / f"{dataset['dataset_id'].lower()}_route.progress.json"

    if dataset["provider"] == "google":
        script = GOOGLE_PS
        api_key = google_key
    else:
        script = KAKAO_PS
        api_key = kakao_key

    if not api_key:
        raise RuntimeError(f"Missing API key for provider {dataset['provider']}")

    cmd = [
        "powershell.exe",
        "-ExecutionPolicy",
        "Bypass",
        "-File",
        str(script),
        "-InputCsv",
        str(matching_csv),
        "-OutputAllCsv",
        str(output_all_csv),
        "-OutputBestCsv",
        str(output_best_csv),
        "-ProgressJson",
        str(progress_json),
        "-ApiKey",
        api_key,
    ]
    run_subprocess(cmd)
    master["datasets"][dataset["dataset_id"]]["route_output_all_csv"] = str(output_all_csv)
    master["datasets"][dataset["dataset_id"]]["route_output_best_csv"] = str(output_best_csv)
    master["datasets"][dataset["dataset_id"]]["route_progress_json"] = str(progress_json)
    write_json(MASTER_PROGRESS_JSON, master)
    return output_all_csv, output_best_csv, progress_json


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--datasets", nargs="*", default=DEFAULT_ORDER)
    parser.add_argument("--skip-route", action="store_true")
    args = parser.parse_args()

    config = load_all_config()
    countries = config["countries"]
    dataset_map = {item["dataset_id"]: item for item in config["datasets"]}
    selected = [dataset_map[item] for item in args.datasets]
    road_map = load_road_map()
    google_key, kakao_key = parse_api_keys()

    master = {
        "status": "running",
        "config_path": str(CONFIG_PATH),
        "road_csv": str(ROAD_CSV),
        "api_txt": str(API_TXT),
        "selected_datasets": [item["dataset_id"] for item in selected],
        "assumptions": config["assumptions"],
        "countries": {},
        "datasets": {item["dataset_id"]: {"status": "pending"} for item in selected},
    }
    write_json(MASTER_PROGRESS_JSON, master)

    country_point_cache = {}
    for dataset in selected:
        dataset_id = dataset["dataset_id"]
        country_key = dataset["country_key"]
        country_cfg = countries[country_key]
        road_km = road_map[country_cfg["road_network_flag_code"]]
        dataset_root = Path(dataset["root_dir"])

        master["datasets"][dataset_id]["status"] = "preparing_points"
        write_json(MASTER_PROGRESS_JSON, master)

        if country_key not in country_point_cache:
            country_point_cache[country_key] = ensure_country_points(country_key, country_cfg, road_km, master)
        points_csv, stats_csv, country_progress_json, target_points = country_point_cache[country_key]

        copied_points_csv, copy_progress_json = copy_points_to_dataset(points_csv, dataset_root)
        master["datasets"][dataset_id].update(
            {
                "country_points_csv": str(points_csv),
                "country_points_progress_json": str(country_progress_json),
                "copied_points_csv": str(copied_points_csv),
                "points_copy_progress_json": str(copy_progress_json),
                "target_points": target_points,
            }
        )
        write_json(MASTER_PROGRESS_JSON, master)

        master["datasets"][dataset_id]["status"] = "normalizing_stations"
        write_json(MASTER_PROGRESS_JSON, master)
        station_csv, _ = normalize_dataset(dataset, master)

        master["datasets"][dataset_id]["status"] = "matching"
        write_json(MASTER_PROGRESS_JSON, master)
        matching_csv, _ = match_dataset(dataset, copied_points_csv, station_csv, master)

        if args.skip_route:
            master["datasets"][dataset_id]["status"] = "prepared_route_skipped"
            write_json(MASTER_PROGRESS_JSON, master)
            continue

        master["datasets"][dataset_id]["status"] = "routing"
        write_json(MASTER_PROGRESS_JSON, master)
        route_dataset(dataset, matching_csv, google_key, kakao_key, master)
        master["datasets"][dataset_id]["status"] = "completed"
        write_json(MASTER_PROGRESS_JSON, master)

    master["status"] = "completed"
    write_json(MASTER_PROGRESS_JSON, master)
    print(json.dumps(master, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()