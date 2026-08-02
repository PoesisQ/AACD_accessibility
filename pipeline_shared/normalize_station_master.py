import argparse
import hashlib
import json
from pathlib import Path

import pandas as pd

ENCODING_FALLBACKS = ["utf-8", "utf-8-sig", "cp949", "euc-kr", "cp932", "shift_jis", "gbk", "latin1"]


def write_progress(progress_path, payload):
    progress_path.parent.mkdir(parents=True, exist_ok=True)
    progress_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def load_config(config_path, dataset_id):
    data = json.loads(Path(config_path).read_text(encoding="utf-8"))
    countries = data["countries"]
    dataset = next(item for item in data["datasets"] if item["dataset_id"] == dataset_id)
    country = countries[dataset["country_key"]]
    return data, country, dataset


def load_csv_with_fallback(path, encodings):
    last_error = None
    for encoding in list(dict.fromkeys(encodings + ENCODING_FALLBACKS)):
        try:
            return pd.read_csv(path, low_memory=False, encoding=encoding), encoding
        except Exception as exc:
            last_error = exc
    raise RuntimeError(f"Unable to read {path}: {last_error}")


def make_station_id(row, dataset_id):
    seed = "|".join(
        [
            dataset_id,
            str(row.get("station_name", "")),
            str(row.get("address", "")),
            str(row.get("lat", "")),
            str(row.get("lon", "")),
        ]
    )
    return hashlib.sha1(seed.encode("utf-8")).hexdigest()[:16]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--dataset-id", required=True)
    parser.add_argument("--output-csv", required=True)
    parser.add_argument("--progress-json", required=True)
    args = parser.parse_args()

    config, country, dataset = load_config(args.config, args.dataset_id)
    source_file = Path(dataset["source_file"])
    output_csv = Path(args.output_csv)
    progress_json = Path(args.progress_json)

    progress = {
        "stage": "starting",
        "dataset_id": dataset["dataset_id"],
        "country_key": dataset["country_key"],
        "country_name": country["country_name"],
        "station_type": dataset["station_type"],
        "provider": dataset["provider"],
        "source_file": str(source_file),
        "output_csv": str(output_csv),
        "status": "running",
    }
    write_progress(progress_json, progress)

    if not source_file.exists():
        raise FileNotFoundError(f"Source file not found: {source_file}")

    raw_df, encoding_used = load_csv_with_fallback(source_file, dataset.get("encoding_candidates", []))
    progress.update(
        {
            "stage": "loaded",
            "encoding_used": encoding_used,
            "raw_rows": int(len(raw_df)),
            "raw_columns": [str(col) for col in raw_df.columns],
        }
    )
    write_progress(progress_json, progress)

    rename_lookup = {}
    for target_col, source_col in dataset["source_columns"].items():
        if source_col not in raw_df.columns:
            raise KeyError(f"Column {source_col} missing from {source_file}")
        rename_lookup[source_col] = target_col

    keep_cols = list(rename_lookup.keys()) + [
        col for col in dataset.get("extra_columns", []) if col in raw_df.columns
    ]
    df = raw_df[keep_cols].copy().rename(columns=rename_lookup)

    if "station_id" not in df.columns:
        df["station_id"] = ""

    df["station_name"] = df["station_name"].astype(str).str.strip()
    df["address"] = df["address"].astype(str).str.strip()
    df["lat"] = pd.to_numeric(df["lat"], errors="coerce")
    df["lon"] = pd.to_numeric(df["lon"], errors="coerce")
    df = df.dropna(subset=["lat", "lon"]).copy()
    df = df[df["lat"].between(-90, 90) & df["lon"].between(-180, 180)].copy()

    empty_station_id = df["station_id"].astype(str).str.strip().isin(["", "nan", "None"])
    if empty_station_id.any():
        df.loc[empty_station_id, "station_id"] = df.loc[empty_station_id].apply(
            lambda row: make_station_id(row, dataset["dataset_id"]),
            axis=1,
        )

    df["country"] = country["country_name"]
    df["country_code"] = country["country_code"]
    df["station_type"] = dataset["station_type"]
    df["dataset_id"] = dataset["dataset_id"]
    df["source_path"] = str(source_file)

    pre_dedupe_rows = len(df)
    dedupe_keys = dataset.get("dedupe_keys", ["station_id"])
    df = df.drop_duplicates(subset=dedupe_keys, keep="first").reset_index(drop=True)

    preferred = [
        "station_id",
        "station_name",
        "address",
        "lat",
        "lon",
        "country",
        "country_code",
        "station_type",
        "dataset_id",
        "source_path",
    ]
    other_cols = [col for col in df.columns if col not in preferred]
    df = df[preferred + other_cols]

    output_csv.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(output_csv, index=False, encoding="utf-8-sig")

    progress.update(
        {
            "stage": "completed",
            "status": "completed",
            "valid_latlon_rows": int(pre_dedupe_rows),
            "dedupe_keys": dedupe_keys,
            "deduped_rows": int(len(df)),
            "duplicates_removed": int(pre_dedupe_rows - len(df)),
            "output_exists": output_csv.exists(),
        }
    )
    write_progress(progress_json, progress)
    print(json.dumps(progress, ensure_ascii=True, indent=2))


if __name__ == "__main__":
    main()