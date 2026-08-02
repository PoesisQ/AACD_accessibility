from pathlib import Path

from pipeline_shared.audit_station_source_contributions import parse_tokens
from pipeline_shared.finalize_station_source_evidence import synchronize_global_master


def test_parse_tokens_deduplicates_and_excludes_coordinate_enrichers() -> None:
    assert parse_tokens(
        "osm_geofabrik; google_places_text_search;openchargemap;osm_geofabrik",
        {"google_places_text_search"},
    ) == ("openchargemap", "osm_geofabrik")


def test_global_sync_maps_regional_ptr_ev_order_to_legacy_ev_ptr_order(
    tmp_path: Path,
) -> None:
    global_master = tmp_path / "global.md"
    global_master.write_text(
        "# Master\n\n"
        "## 8. Region\n\n"
        "| English | 中文 | ISO3 | 电 | 油 | 气 | 氢 |\n"
        "|---|---|---|---|---|---|---|\n"
        "| Alpha | 阿尔法 | AAA | old-ev | old-ptr | old-cng | old-hyd |\n\n"
        "## 9. Next\n",
        encoding="utf-8",
    )
    regional_text = (
        "# Region\n\n"
        "| English | 中文 | ISO3 | PTR | EV | CNG | HYD |\n"
        "|---|---|---|---|---|---|---|\n"
        "| Alpha | 阿尔法 | AAA | new-ptr | new-ev | new-cng | new-hyd |\n"
    )
    synchronize_global_master(
        global_master=global_master,
        global_heading="8. Region",
        regional_text=regional_text,
        overwrite=True,
    )
    text = global_master.read_text(encoding="utf-8")
    assert (
        "| Alpha | 阿尔法 | AAA | new-ev | new-ptr | new-cng | new-hyd |"
        in text
    )
