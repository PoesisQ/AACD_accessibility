from pathlib import Path

import pytest

from pipeline_shared import cleanup_osmium_temp_indexes as cleanup
from pipeline_shared import pull_multi_region_route_results as route_pull
from pipeline_shared import run_road_simpoint_recovery_sequential as sequential


def test_cleanup_prefix_must_be_specific_filename_only() -> None:
    with pytest.raises(ValueError):
        cleanup.validate_prefix("short")
    with pytest.raises(ValueError):
        cleanup.validate_prefix("../multi_region_road_simpoint_recovery_20260730")
    assert (
        cleanup.validate_prefix(
            "multi_region_road_simpoint_recovery_2026-07-30T10-30-30Z_"
        )
        == "multi_region_road_simpoint_recovery_2026-07-30T10-30-30Z_"
    )


def test_sequential_cleanup_removes_only_immediate_idx_children(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    index_parent = tmp_path / "approved"
    index_root = index_parent / "run"
    index_root.mkdir(parents=True)
    target = index_root / "generated.idx"
    target.write_bytes(b"12345")
    preserved = index_root / "preserve.txt"
    preserved.write_text("keep", encoding="utf-8")
    nested = index_root / "nested"
    nested.mkdir()
    nested_target = nested / "nested.idx"
    nested_target.write_bytes(b"do not recurse")
    monkeypatch.setattr(sequential, "DEFAULT_INDEX_PARENT", index_parent)

    count, size = sequential.clean_exclusive_index_root(index_root)

    assert (count, size) == (1, 5)
    assert not target.exists()
    assert preserved.is_file()
    assert nested_target.is_file()


def test_sequential_cleanup_rejects_unapproved_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    approved = tmp_path / "approved"
    approved.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    monkeypatch.setattr(sequential, "DEFAULT_INDEX_PARENT", approved)

    with pytest.raises(ValueError):
        sequential.clean_exclusive_index_root(outside)


def test_route_pull_remote_control_names_are_basenames() -> None:
    assert route_pull.safe_filename("valid_remainder_state.csv") == (
        "valid_remainder_state.csv"
    )
    with pytest.raises(ValueError):
        route_pull.safe_filename("../state.csv")
    with pytest.raises(ValueError):
        route_pull.safe_filename("control/state.csv")
    assert route_pull.safe_tag("valid remainder") == "valid_remainder"
