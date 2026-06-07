from __future__ import annotations

import argparse
import csv
import json
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Dict, List

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.google_api_keys import load_google_key_pool


DEFAULT_MATCHING = REPO_ROOT / "MiddleEast_NorthAfrica" / "ARE" / "EV" / "Matching" / "nearest_are_ev_two.csv"
DEFAULT_OUTPUT = REPO_ROOT / "Pipeline_shared" / "logs" / "server_google_route_probe_results.json"
DEFAULT_PROGRESS = REPO_ROOT / "Pipeline_shared" / "logs" / "server_google_route_probe.progress.json"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Probe Google Distance Matrix from a remote server over SSH.")
    parser.add_argument("--matching-csv", type=Path, default=DEFAULT_MATCHING)
    parser.add_argument("--output-json", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--host", default="8.216.51.65")
    parser.add_argument("--user", default="root")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--identity-file", type=Path, default=Path(r"C:\Users\y_mai\.ssh\tryout101.pem"))
    return parser.parse_args()


def timestamp_utc() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def load_sample_pair(path: Path) -> Dict[str, str]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            origin_lon = str(row.get("origin_lon", "")).strip()
            origin_lat = str(row.get("origin_lat", "")).strip()
            station_lon = str(row.get("candidate_station_lon", "")).strip()
            station_lat = str(row.get("candidate_station_lat", "")).strip()
            if origin_lon and origin_lat and station_lon and station_lat:
                return {
                    "origin": f"{origin_lat},{origin_lon}",
                    "destination": f"{station_lat},{station_lon}",
                    "country_code": str(row.get("country_code", "ARE")).strip() or "ARE",
                    "station_type": str(row.get("station_type", "EV")).strip() or "EV",
                    "candidate_station_id": str(row.get("candidate_station_id", "")).strip(),
                }
    raise RuntimeError(f"No usable origin/destination pair found in {path}")


def write_progress(path: Path, payload: Dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def run_remote_probe(
    host: str,
    user: str,
    port: int,
    identity_file: Path,
    payload: Dict[str, object],
) -> Dict[str, object]:
    remote_command = "python3 -c " + shlex.quote("import sys; exec(sys.stdin.read())")
    remote_code = f"""
import concurrent.futures
import json
import time
import urllib.parse
import urllib.request

p = {json.dumps(payload, ensure_ascii=False)}
orig = p["origin"]
dest = p["destination"]
keys = p["keys"]
aliases = p["aliases"]
conc = int(p["concurrency"])
url_base = "https://maps.googleapis.com/maps/api/distancematrix/json"

def one(i):
    key = keys[i % len(keys)]
    alias = aliases[i % len(aliases)]
    params = {{
        "origins": orig,
        "destinations": dest,
        "mode": "driving",
        "language": "en",
        "key": key,
    }}
    url = url_base + "?" + urllib.parse.urlencode(params)
    t0 = time.time()
    try:
        with urllib.request.urlopen(url, timeout=45) as response:
            body = json.loads(response.read().decode("utf-8", "replace"))
        row = ((body.get("rows") or [{{}}])[0])
        element = ((row.get("elements") or [{{}}])[0])
        return {{
            "key_alias": alias,
            "ok": body.get("status") == "OK" and element.get("status") == "OK",
            "provider_status": body.get("status"),
            "element_status": element.get("status"),
            "duration_sec": ((element.get("duration") or {{}}).get("value")),
            "distance_m": ((element.get("distance") or {{}}).get("value")),
            "elapsed_sec": round(time.time() - t0, 3),
        }}
    except Exception as exc:
        return {{
            "key_alias": alias,
            "ok": False,
            "error": repr(exc),
            "elapsed_sec": round(time.time() - t0, 3),
        }}

t1 = time.time()
with concurrent.futures.ThreadPoolExecutor(max_workers=conc) as executor:
    results = list(executor.map(one, range(conc)))
print(json.dumps({{
    "concurrency": conc,
    "total_elapsed_sec": round(time.time() - t1, 3),
    "results": results,
}}, ensure_ascii=False))
""".strip()
    command = [
        "ssh",
        "-i",
        str(identity_file),
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=accept-new",
        "-o",
        "ConnectTimeout=15",
        "-p",
        str(port),
        f"{user}@{host}",
        remote_command,
    ]
    completed = subprocess.run(
        command,
        input=remote_code,
        text=True,
        capture_output=True,
        check=False,
    )
    return {
        "returncode": completed.returncode,
        "stdout": completed.stdout.strip(),
        "stderr": completed.stderr.strip(),
    }


def main() -> None:
    args = parse_args()
    sample = load_sample_pair(args.matching_csv)
    key_pool = load_google_key_pool("distance", api_md_path=REPO_ROOT / "API.md")
    keys = list(key_pool["all_keys"])
    aliases = [str(key_pool["alias_map"][key]) for key in keys]
    progress = {
        "schema_version": "1.0",
        "task_id": f"server_google_probe_{timestamp_utc().replace(':', '-')}",
        "stage": "server_google_route_probe",
        "status": "running",
        "started_at_utc": timestamp_utc(),
        "message": "Preparing remote Google route probe.",
        "updated_at_utc": timestamp_utc(),
    }
    write_progress(args.progress_json, progress)

    results: List[Dict[str, object]] = []
    concurrency_plan = sorted({1, 2, 3, 4, len(keys)})
    for concurrency in concurrency_plan:
        payload = {
            "origin": sample["origin"],
            "destination": sample["destination"],
            "keys": keys[: max(concurrency, 1)],
            "aliases": aliases[: max(concurrency, 1)],
            "concurrency": concurrency,
        }
        progress["message"] = f"Running remote probe at concurrency={concurrency}."
        progress["updated_at_utc"] = timestamp_utc()
        write_progress(args.progress_json, progress)
        probe = run_remote_probe(
            host=args.host,
            user=args.user,
            port=args.port,
            identity_file=args.identity_file,
            payload=payload,
        )
        result_entry: Dict[str, object] = {
            "concurrency": concurrency,
            "key_count_used": len(payload["keys"]),
            "returncode": probe["returncode"],
        }
        if probe["stdout"]:
            try:
                result_entry["remote_result"] = json.loads(str(probe["stdout"]))
            except json.JSONDecodeError:
                result_entry["remote_stdout_raw"] = probe["stdout"]
        if probe["stderr"]:
            result_entry["remote_stderr"] = probe["stderr"]
        results.append(result_entry)

    output_payload = {
        "schema_version": "1.0",
        "generated_at_utc": timestamp_utc(),
        "host": args.host,
        "user": args.user,
        "port": args.port,
        "matching_csv": args.matching_csv.as_posix(),
        "sample_country_code": sample["country_code"],
        "sample_station_type": sample["station_type"],
        "sample_candidate_station_id": sample["candidate_station_id"],
        "key_section": str(key_pool["section_used"]),
        "configured_active_key_count": len(key_pool["active_keys"]),
        "configured_reserve_key_count": len(key_pool["reserve_keys"]),
        "tests": results,
    }
    args.output_json.parent.mkdir(parents=True, exist_ok=True)
    args.output_json.write_text(json.dumps(output_payload, ensure_ascii=False, indent=2), encoding="utf-8")

    progress["status"] = "completed"
    progress["message"] = "Remote Google route probe completed."
    progress["updated_at_utc"] = timestamp_utc()
    progress["output_files"] = [args.output_json.as_posix()]
    write_progress(args.progress_json, progress)
    print(json.dumps(output_payload, ensure_ascii=False))


if __name__ == "__main__":
    main()
