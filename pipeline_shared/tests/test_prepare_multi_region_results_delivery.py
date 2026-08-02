from pathlib import Path

import pytest

from pipeline_shared.prepare_multi_region_results_delivery import (
    sync_results_missing_note,
)


def test_sync_results_missing_note_creates_identical_copy(tmp_path: Path) -> None:
    source = tmp_path / "Sources/MISSING_AND_EXCLUDED.md"
    source.parent.mkdir()
    source.write_text("current evidence\n", encoding="utf-8")

    destination = sync_results_missing_note(tmp_path, overwrite=False)

    assert destination.read_bytes() == source.read_bytes()


def test_sync_results_missing_note_requires_overwrite_for_stale_copy(
    tmp_path: Path,
) -> None:
    source = tmp_path / "Sources/MISSING_AND_EXCLUDED.md"
    destination = tmp_path / "Results/MISSING_AND_EXCLUDED.md"
    source.parent.mkdir()
    destination.parent.mkdir()
    source.write_text("current evidence\n", encoding="utf-8")
    destination.write_text("stale evidence\n", encoding="utf-8")

    with pytest.raises(RuntimeError, match="requires --overwrite"):
        sync_results_missing_note(tmp_path, overwrite=False)

    sync_results_missing_note(tmp_path, overwrite=True)
    assert destination.read_bytes() == source.read_bytes()
