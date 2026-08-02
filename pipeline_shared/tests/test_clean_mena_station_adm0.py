from pipeline_shared.clean_mena_station_adm0 import (
    allowed_boundary_exception,
    annotate_exception,
)


def row(source_name: str = "adnoc_station_finder") -> dict:
    return {
        "country_code": "ARE",
        "station_type": "PTR",
        "station_id": "x",
        "source_name": source_name,
        "source_attributes_json": "{}",
    }


def test_boundary_exception_policy_is_bounded_and_source_aware() -> None:
    assert allowed_boundary_exception("ARE", row(), 0.079)
    assert not allowed_boundary_exception("ARE", row(), 0.081)
    assert not allowed_boundary_exception(
        "ARE", row("osm_geofabrik"), 0.001
    )
    assert allowed_boundary_exception("QAT", row("qat_woqod"), 0.01)
    assert not allowed_boundary_exception("QAT", row("qat_woqod"), 0.021)
    assert not allowed_boundary_exception(
        "ISR", row("isr_ev_government_dataset"), 0.001
    )


def test_exception_annotation_is_machine_readable() -> None:
    output = annotate_exception(row(), 0.01, "ARE")
    assert "adm0_boundary_exception_distance_degrees" in output[
        "source_attributes_json"
    ]
    assert "mena_non_osm_are_le_0.08" in output["source_attributes_json"]
