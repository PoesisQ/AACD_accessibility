from pathlib import Path

from pipeline_shared.finalize_station_source_evidence import (
    synchronize_global_master,
)


def test_global_sync_can_update_subset_without_touching_other_rows(
    tmp_path: Path,
) -> None:
    global_master = tmp_path / "global.md"
    global_master.write_text(
        "# Master\n\n"
        "## 2. Region\n\n"
        "| English | 中文 | ISO3 | EV | PTR | CNG | HYD |\n"
        "|---|---|---|---|---|---|---|\n"
        "| United States | 美国 | USA | keep-ev | keep-ptr | keep-cng | keep-hyd |\n"
        "| Canada | 加拿大 | CAN | old-ev | old-ptr | old-cng | old-hyd |\n\n"
        "## 3. Next\n",
        encoding="utf-8",
    )
    regional_text = (
        "# Canada\n\n"
        "| English | 中文 | ISO3 | PTR | EV | CNG | HYD |\n"
        "|---|---|---|---|---|---|---|\n"
        "| Canada | 加拿大 | CAN | new-ptr | new-ev | new-cng | new-hyd |\n"
    )

    synchronize_global_master(
        global_master=global_master,
        global_heading="2. Region",
        regional_text=regional_text,
        overwrite=True,
        allow_subset=True,
    )

    text = global_master.read_text(encoding="utf-8")
    assert (
        "| United States | 美国 | USA | keep-ev | keep-ptr | keep-cng | keep-hyd |"
        in text
    )
    assert (
        "| Canada | 加拿大 | CAN | new-ev | new-ptr | new-cng | new-hyd |"
        in text
    )
