from __future__ import annotations

from argparse import Namespace

from pipeline_shared.validate_region_source_inventory import (
    apply_region_defaults,
    find_table,
    station_type_indices,
)


def test_find_table_accepts_canonical_iso3_header() -> None:
    lines = [
        "| English | 中文 | ISO3 | PTR | EV | CNG | HYD |",
        "|---|---|---|---|---|---|---|",
        "| Fiji | 斐济 | FJI | source | | | |",
    ]

    rows = find_table(lines, ("English", "中文", "ISO3"))

    assert rows[0][2] == "FJI"


def test_find_table_accepts_legacy_suggested_iso3_header() -> None:
    lines = [
        "| English | 中文 | 建议 ISO3 | 电 | 油 | 气 | 氢 |",
        "|---|---|---|---|---|---|---|",
        "| Fiji | 斐济 | FJI | | source | | |",
    ]

    rows = find_table(lines, ("English", "中文", "ISO3"))

    assert rows[0][2] == "FJI"


def test_station_type_indices_supports_legacy_and_canonical_orders() -> None:
    legacy = station_type_indices(["English", "中文", "建议 ISO3", "电", "油", "气", "氢"])
    canonical = station_type_indices(
        [
            "English",
            "中文",
            "ISO3",
            "石油/汽油站（PTR）",
            "电动汽车充电站（EV）",
            "压缩天然气站（CNG）",
            "加氢站（HYD）",
        ]
    )

    assert legacy == {"PTR": 4, "EV": 3, "CNG": 5, "HYD": 6}
    assert canonical == {"PTR": 3, "EV": 4, "CNG": 5, "HYD": 6}


def test_region_group_selects_region_scoped_default_paths() -> None:
    args = Namespace(
        region_group="South_Asia",
        region_table=None,
        provider_map=None,
        stations_csv=None,
        audit_csv=None,
        progress_json=None,
        qa_json=None,
        package_member=None,
        expected_country_count=None,
    )

    resolved = apply_region_defaults(args)

    assert resolved.region_table.as_posix().endswith(
        "South_Asia/Sources/位置信息及来源.md"
    )
    assert resolved.provider_map.as_posix().endswith(
        "South_Asia/Sources/source_inventory_provider_map.json"
    )
    assert resolved.stations_csv.as_posix().endswith(
        "South_Asia/Results/stations_standardized_merged.csv"
    )
    assert resolved.package_member == "Sources/位置信息及来源.md"
    assert resolved.expected_country_count == 8
