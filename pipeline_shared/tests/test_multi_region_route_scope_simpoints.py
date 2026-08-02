from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest
from shapely.geometry import box
from shapely.prepared import prep

from pipeline_shared.multi_region_route_scope import validate_simpoints
from pipeline_shared.recover_multi_region_road_simpoints import (
    country_progress_is_complete,
    is_fatal_index_infrastructure_error,
    required_file_index_free_bytes,
    select_inside_road_points,
    source_is_road_valid,
)


FIELDS = [
    "country_name",
    "country_code",
    "origin_index",
    "origin_lon",
    "origin_lat",
    "origin_region_name",
    "origin_region_code",
    "origin_road_type",
    "source_pbf",
    "sample_domain_method",
]


def write_case(
    root: Path,
    *,
    road_type: str = "residential",
    source_pbf: str = "country-latest.osm.pbf",
    point_count_final: int = 1,
    road_km: float = 10.0,
    segments: int = 5,
) -> tuple[Path, Path]:
    csv_path = root / "simpoints_tst.csv"
    with csv_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerow(
            {
                "country_name": "Test",
                "country_code": "TST",
                "origin_index": 0,
                "origin_lon": 1,
                "origin_lat": 2,
                "origin_region_name": "",
                "origin_region_code": "",
                "origin_road_type": road_type,
                "source_pbf": source_pbf,
                "sample_domain_method": "adm0_polygon_segment_filter",
            }
        )
    qa_path = csv_path.with_suffix(".qa.json")
    csv_path.with_name(f"{csv_path.stem}_stats.csv").write_text(
        "country_code,highway_type,highway_length_km\nTST,residential,10\n",
        encoding="utf-8",
    )
    qa_path.write_text(
        json.dumps(
            {
                "status": "completed",
                "error_count": 0,
                "output_row_count": 1,
                "point_count_final": point_count_final,
                "points_outside_boundary_count": 0,
                "osm_measured_road_length_km": road_km,
                "osm_road_segment_count": segments,
            }
        ),
        encoding="utf-8",
    )
    csv_path.with_suffix(".progress.json").write_text(
        json.dumps(
            {
                "status": "completed",
                "total_items": 1,
                "processed_items": 1,
                "success_count": 1,
                "failure_count": 0,
            }
        ),
        encoding="utf-8",
    )
    return csv_path, qa_path


def test_validate_simpoints_accepts_proven_road_sample(tmp_path):
    csv_path, qa_path = write_case(tmp_path)
    count, name, digest = validate_simpoints(csv_path, qa_path, "TST")
    assert count == 1
    assert name == "Test"
    assert len(digest) == 64


def test_recovery_resume_recognizes_existing_valid_road_sample(tmp_path):
    csv_path, qa_path = write_case(tmp_path)
    assert source_is_road_valid(csv_path, qa_path)


def test_recovery_resume_rejects_existing_fallback_sample(tmp_path):
    csv_path, qa_path = write_case(
        tmp_path,
        road_type="adm0_polygon",
        source_pbf="adm0_polygon_fallback",
    )
    assert not source_is_road_valid(csv_path, qa_path)


def test_recovery_resume_requires_terminal_exact_progress(tmp_path):
    progress_path = tmp_path / "simpoints_tst.progress.json"
    progress_path.write_text(
        json.dumps(
            {
                "status": "completed",
                "total_items": 1,
                "processed_items": 1,
                "success_count": 1,
                "failure_count": 0,
            }
        ),
        encoding="utf-8",
    )
    assert country_progress_is_complete(progress_path, 1)
    payload = json.loads(progress_path.read_text(encoding="utf-8"))
    payload["status"] = "running"
    progress_path.write_text(json.dumps(payload), encoding="utf-8")
    assert not country_progress_is_complete(progress_path, 1)


def test_file_index_preflight_has_floor_and_scales_with_pbf():
    assert required_file_index_free_bytes(1) == 8 * 1024**3
    assert required_file_index_free_bytes(3 * 1024**3) == 12 * 1024**3


@pytest.mark.parametrize(
    "message",
    [
        "Could not resize file: The printer is out of paper.",
        "No space left on device",
        "Insufficient free space on explicit osmium index volume",
    ],
)
def test_index_storage_failure_is_fatal_for_batch(message):
    assert is_fatal_index_infrastructure_error(RuntimeError(message))


@pytest.mark.parametrize(
    ("road_type", "source_pbf"),
    [
        ("adm0_polygon", "adm0_polygon_fallback"),
        ("residential", "adm0_polygon_fallback"),
    ],
)
def test_validate_simpoints_rejects_polygon_fallback(tmp_path, road_type, source_pbf):
    csv_path, qa_path = write_case(
        tmp_path, road_type=road_type, source_pbf=source_pbf
    )
    with pytest.raises(ValueError, match="without road/PBF evidence"):
        validate_simpoints(csv_path, qa_path, "TST")


def test_validate_simpoints_rejects_intended_count_mismatch(tmp_path):
    csv_path, qa_path = write_case(tmp_path, point_count_final=2)
    with pytest.raises(ValueError, match="point_count_final"):
        validate_simpoints(csv_path, qa_path, "TST")


def test_validate_simpoints_rejects_missing_road_measurement(tmp_path):
    csv_path, qa_path = write_case(tmp_path, road_km=0, segments=0)
    with pytest.raises(ValueError, match="positive OSM road length"):
        validate_simpoints(csv_path, qa_path, "TST")


def test_validate_simpoints_rejects_nonterminal_progress(tmp_path):
    csv_path, qa_path = write_case(tmp_path)
    progress_path = csv_path.with_suffix(".progress.json")
    payload = json.loads(progress_path.read_text(encoding="utf-8"))
    payload["status"] = "running"
    progress_path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match="not terminal"):
        validate_simpoints(csv_path, qa_path, "TST")


def test_road_oversample_rejects_outside_and_keeps_exact_count():
    points = [
        {"origin_lon": 0.1, "origin_lat": 0.1, "origin_road_type": "residential"},
        {"origin_lon": 0.2, "origin_lat": 0.2, "origin_road_type": "primary"},
        {"origin_lon": 2.0, "origin_lat": 2.0, "origin_road_type": "track"},
    ]
    selected, rejected = select_inside_road_points(
        points, prep(box(0, 0, 1, 1)), expected=2, seed=7
    )
    assert len(selected) == 2
    assert rejected == 1
    assert all(float(point["origin_lon"]) < 1 for point in selected)


def test_road_oversample_fails_when_inside_pool_is_too_small():
    with pytest.raises(RuntimeError, match="oversampled road points"):
        select_inside_road_points(
            [{"origin_lon": 2, "origin_lat": 2}],
            prep(box(0, 0, 1, 1)),
            expected=1,
            seed=7,
        )
