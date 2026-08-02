from pipeline_shared.normalize_mena_legacy_provenance import (
    mapped_sources,
    normalize_legacy_rows,
)


def test_mena_combined_legacy_label_becomes_two_tokens() -> None:
    tokens, urls = mapped_sources("OSM | Israel Petrol XLSX", "ISR")
    assert tokens == ["osm_geofabrik", "isr_petrol_government_dataset"]
    assert len(urls) == 2


def test_eviq_is_country_specific() -> None:
    assert mapped_sources("EVIQ", "IRQ")[0] == ["irq_eviq"]
    assert mapped_sources("EVIQ", "SAU")[0] == ["sau_eviq"]


def test_normalized_tokens_are_idempotent() -> None:
    tokens, _ = mapped_sources(
        "adnoc_station_finder;osm_geofabrik", "ARE"
    )
    assert tokens == ["adnoc_station_finder", "osm_geofabrik"]


def test_legacy_osm_uses_station_id_as_stable_source_record_id() -> None:
    row = {
        "station_id": "osm_way_123",
        "station_type": "PTR",
        "source_name": "OSM",
        "source_record_id": "123 | 122",
    }
    normalized = normalize_legacy_rows([row], "ARE")[0]
    assert normalized["source_record_id"] == "osm_way_123"
