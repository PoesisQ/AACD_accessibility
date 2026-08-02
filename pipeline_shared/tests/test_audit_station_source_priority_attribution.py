from pipeline_shared.audit_station_source_priority_attribution import (
    DEFAULT_PRIORITY,
    choose_owner,
    parse_tokens,
    station_tables,
)


def test_parse_tokens_excludes_enrichers_and_deduplicates() -> None:
    assert parse_tokens(
        "google_geocoding;openchargemap;openchargemap;official_registry",
        {"google_geocoding"},
    ) == ("official_registry", "openchargemap")


def test_configured_priority_wins_independent_of_token_order() -> None:
    owner, rank, rule = choose_owner(
        ("official_registry", "fsq_os_iceberg", "osm_geofabrik"),
        DEFAULT_PRIORITY,
    )
    assert owner == "osm_geofabrik"
    assert rank == 1
    assert rule == "configured_priority"


def test_fallback_is_stable_and_missing_is_explicit() -> None:
    assert choose_owner(("z_source", "a_source"), DEFAULT_PRIORITY) == (
        "a_source",
        len(DEFAULT_PRIORITY) + 1,
        "stable_lexicographic_fallback",
    )
    assert choose_owner((), DEFAULT_PRIORITY) == (
        "",
        0,
        "missing_non_enricher_source",
    )


def test_station_tables_accepts_explicit_korea_japan_legacy_names(tmp_path) -> None:
    legacy = (
        tmp_path
        / "Korea_Japan"
        / "JPN"
        / "CNG"
        / "Stations"
        / "stations_jp_cng_standardized.csv"
    )
    legacy.parent.mkdir(parents=True)
    legacy.write_text("station_id\nJPN_CNG_1\n", encoding="utf-8")

    assert station_tables(tmp_path, ["Korea_Japan"], set()) == [
        ("Korea_Japan", "JPN", "CNG", legacy, "jpn_ngvj_cng")
    ]
