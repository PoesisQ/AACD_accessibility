from pathlib import Path
import json

from shapely.geometry import box

from pipeline_shared.google_places_text_search_recovery import (
    acquire_run_lock,
    choose_candidate,
    existing_materialization_targets,
    release_run_lock,
    rematerialize_places_output,
    rematerialize_generic_pending,
    residual_pending_groups,
    score_candidate,
)


def test_places_run_lock_rejects_duplicate(tmp_path) -> None:
    lock_path, token = acquire_run_lock(tmp_path)
    try:
        try:
            acquire_run_lock(tmp_path)
            assert False, "duplicate lock acquisition should fail"
        except RuntimeError as exc:
            assert "already locked" in str(exc)
    finally:
        release_run_lock(lock_path, token)
    assert not lock_path.exists()


def test_places_preflight_finds_all_existing_generated_targets(tmp_path) -> None:
    station_dir = tmp_path / "Region" / "BGD" / "CNG" / "Stations"
    station_dir.mkdir(parents=True)
    expected = {
        station_dir
        / "stations_bgd_cng_google_places_text_search_standardized.csv",
        station_dir / "stations_bgd_cng_address_only_pending_geocode.csv",
        station_dir
        / "stations_bgd_cng_bgd_rpgcl_address_only_pending_geocode.csv",
    }
    for path in expected:
        path.write_text("header\n", encoding="utf-8")
    jobs = [
        (
            {"country_code": "BGD"},
            {
                "country_code": "BGD",
                "station_type": "CNG",
                "source_name": "bgd_rpgcl",
            },
        )
    ]
    assert set(
        existing_materialization_targets(tmp_path, Path("Region"), jobs)
    ) == expected


def test_trusted_address_source_accepts_named_site_without_station_type() -> None:
    source = {
        "station_type": "CNG",
        "station_name": "CNG refueling An Suong station",
        "station_address": "An Suong Bus Stop, Ho Chi Minh City",
    }
    candidate = {
        "id": "place",
        "displayName": {"text": "An Suong Bus Station"},
        "formattedAddress": "An Suong, Ho Chi Minh City, Vietnam",
        "location": {"latitude": 10.84, "longitude": 106.61},
        "types": ["transit_depot"],
        "businessStatus": "OPERATIONAL",
    }
    boundary = box(102, 8, 110, 24)
    assert score_candidate(source, candidate, boundary)["accepted"] is False
    assert (
        score_candidate(
            source,
            candidate,
            boundary,
            trusted_address_source=True,
        )["accepted"]
        is True
    )


def test_trusted_address_source_rejects_weak_unrelated_host() -> None:
    source = {
        "station_type": "EV",
        "station_name": "ANERT-EESL Sangamukham Kerala",
        "station_address": (
            "Sanghumukham DTPC office, Shanghumukham beach, "
            "Thiruvananthapuram, Kerala, India"
        ),
    }
    candidate = {
        "id": "tourism",
        "displayName": {"text": "Kerala Responsible Tourism Mission Society"},
        "formattedAddress": (
            "Department of Tourism Office, Park View, "
            "Thiruvananthapuram, Kerala 695033"
        ),
        "location": {"latitude": 8.5079449, "longitude": 76.95357},
        "types": ["tourist_information_center", "travel_agency"],
        "businessStatus": "OPERATIONAL",
    }
    boundary = box(68, 6, 98, 38)
    assert (
        score_candidate(
            source,
            candidate,
            boundary,
            trusted_address_source=True,
        )["accepted"]
        is False
    )


def test_required_place_token_rejects_right_type_in_wrong_city() -> None:
    source = {
        "station_type": "CNG",
        "station_name": "Afghanistan First CNG Station",
        "station_address": "Sheberghan City, Jawzjan Province, Afghanistan",
        "source_attributes_json": '{"required_place_tokens":["Sheberghan"]}',
    }
    candidate = {
        "id": "wrong-city",
        "displayName": {"text": "Afghan petrol"},
        "formattedAddress": "Mazar-i-Sharif, Afghanistan",
        "location": {"latitude": 36.73, "longitude": 67.20},
        "types": ["gas_station"],
        "businessStatus": "OPERATIONAL",
    }
    boundary = box(60, 29, 75, 39)
    scored = score_candidate(
        source,
        candidate,
        boundary,
        trusted_address_source=True,
        require_station_semantics=True,
    )
    assert scored["required_place_tokens_ok"] is False
    assert scored["accepted"] is False


def test_trusted_source_rejects_kamal_as_amal_despite_station_type() -> None:
    source = {
        "station_type": "PTR",
        "station_name": "Station Kamal Fils",
        "station_address": "Grande Comore, Comoros",
    }
    candidate = {
        "id": "wrong-similar-name",
        "displayName": {"text": "Station Amal"},
        "formattedAddress": "R9CM+FGM, Paje",
        "location": {"latitude": -11.70, "longitude": 43.25},
        "types": ["gas_station"],
        "businessStatus": "OPERATIONAL",
    }
    scored = score_candidate(
        source,
        candidate,
        box(43.0, -13.0, 45.0, -11.0),
        trusted_address_source=True,
        require_station_semantics=True,
    )
    assert scored["meaningful_name_evidence"] is False
    assert scored["accepted"] is False


def test_trusted_source_accepts_compact_spacing_variant() -> None:
    source = {
        "station_type": "PTR",
        "station_name": "Station Bon Zami",
        "station_address": "Iconi, Grande Comore, Comoros",
    }
    candidate = {
        "id": "spacing-variant",
        "displayName": {"text": "Bonzami ICONI Malouzini"},
        "formattedAddress": "Iconi, Grande Comore, Comoros",
        "location": {"latitude": -11.74, "longitude": 43.23},
        "types": ["gas_station"],
        "businessStatus": "OPERATIONAL",
    }
    scored = score_candidate(
        source,
        candidate,
        box(43.0, -13.0, 45.0, -11.0),
        trusted_address_source=True,
        require_station_semantics=True,
    )
    assert scored["meaningful_name_evidence"] is True
    assert scored["accepted"] is True


def test_trusted_cng_accepts_explicit_cng_at_required_official_address() -> None:
    source = {
        "station_type": "CNG",
        "station_name": "MOL CNG",
        "station_address": "1112 Budapest, Budaörsi út 126, Hungary",
        "source_attributes_json": (
            '{"required_place_tokens":["Budapest","Budaörsi","126"]}'
        ),
    }
    candidate = {
        "id": "rebranded-cng",
        "displayName": {"text": "MVM Mobiliti Kft. CNG töltőállomás"},
        "formattedAddress": "Budapest, Budaörsi út 126, 1118",
        "location": {"latitude": 47.4643, "longitude": 19.0111},
        "types": ["point_of_interest"],
        "businessStatus": "OPERATIONAL",
    }
    scored = score_candidate(
        source,
        candidate,
        box(16, 45, 23, 49),
        trusted_address_source=True,
        require_station_semantics=True,
    )
    assert scored["required_place_tokens_ok"] is True
    assert scored["accepted"] is True


def test_trusted_cng_rejects_wrong_required_house_number() -> None:
    source = {
        "station_type": "CNG",
        "station_name": "SHELL CNG",
        "station_address": "1037 Budapest, Bécsi út 252, Hungary",
        "source_attributes_json": (
            '{"required_place_tokens":["Budapest","Bécsi","252"]}'
        ),
    }
    candidate = {
        "id": "wrong-house",
        "displayName": {"text": "Shell"},
        "formattedAddress": "Budapest, Bécsi út 277, 1037",
        "location": {"latitude": 47.5533, "longitude": 19.0280},
        "types": ["gas_station"],
        "businessStatus": "OPERATIONAL",
    }
    scored = score_candidate(
        source,
        candidate,
        box(16, 45, 23, 49),
        trusted_address_source=True,
        require_station_semantics=True,
    )
    assert scored["required_place_tokens_ok"] is False
    assert scored["accepted"] is False


def test_semantic_required_rejects_exact_nonstation_business() -> None:
    source = {
        "station_type": "PTR",
        "station_name": "Malalathunga Construction (Pvt) Ltd",
        "station_address": "Matara, Sri Lanka",
    }
    candidate = {
        "id": "contractor",
        "displayName": {"text": "Malalathunga Constructions Pvt Ltd"},
        "formattedAddress": "Matara, Sri Lanka",
        "location": {"latitude": 5.95, "longitude": 80.55},
        "types": ["general_contractor", "establishment"],
        "businessStatus": "OPERATIONAL",
    }
    boundary = box(79, 5, 82, 10)
    assert (
        score_candidate(
            source,
            candidate,
            boundary,
            trusted_address_source=True,
            require_station_semantics=True,
        )["accepted"]
        is False
    )


def test_operator_alias_selects_exact_branded_station() -> None:
    source = {
        "station_type": "EV",
        "station_name": "Mayangone solar-powered EV charging station",
        "station_address": (
            "No 18, Kyaik Waing Pagoda Road and Shwe Yadanar Street "
            "Corner, Ward 6, Mayangone Township, Yangon, Myanmar"
        ),
        "source_attributes_json": (
            '{"operator":"Sandisolar Co., Ltd",'
            '"operator_aliases":["SD+ EV Charging Station"]}'
        ),
    }
    candidates = [
        {
            "id": "wrong",
            "displayName": {"text": "MG Charging Station"},
            "formattedAddress": "Kabar Aye Pagoda Road, Yangon",
            "location": {"latitude": 16.83, "longitude": 96.15},
            "types": ["electric_vehicle_charging_station"],
            "businessStatus": "OPERATIONAL",
        },
        {
            "id": "right",
            "displayName": {"text": "SD+ EV Charging Station"},
            "formattedAddress": "Yangon",
            "location": {"latitude": 16.8645, "longitude": 96.1404},
            "types": ["electric_vehicle_charging_station"],
            "businessStatus": "OPERATIONAL",
        },
    ]
    selected, _ = choose_candidate(
        source,
        candidates,
        box(95, 15, 98, 18),
        trusted_address_source=True,
        require_station_semantics=True,
    )
    assert selected["candidate"]["id"] == "right"


def test_accepts_matching_fuel_station_inside_country() -> None:
    source = {
        "station_type": "PTR",
        "station_name": "Paray Service Station",
        "station_address": "Paray Service Station, Port Vila, Vanuatu",
    }
    candidate = {
        "id": "place-1",
        "displayName": {"text": "Paray Service Station"},
        "formattedAddress": "Port Vila, Vanuatu",
        "location": {"latitude": -17.74, "longitude": 168.31},
        "types": ["gas_station"],
        "primaryType": "gas_station",
        "businessStatus": "OPERATIONAL",
    }
    selected, _ = choose_candidate(source, [candidate], box(166, -21, 171, -13))
    assert selected["accepted"] is True


def test_rejects_in_country_wrong_category() -> None:
    source = {
        "station_type": "PTR",
        "station_name": "Tropical Service Station",
        "station_address": "Port Vila, Vanuatu",
    }
    candidate = {
        "id": "place-2",
        "displayName": {"text": "Tropical School"},
        "formattedAddress": "Port Vila, Vanuatu",
        "location": {"latitude": -17.74, "longitude": 168.31},
        "types": ["school"],
        "primaryType": "school",
        "businessStatus": "OPERATIONAL",
    }
    selected, scored = choose_candidate(source, [candidate], box(166, -21, 171, -13))
    assert not selected
    assert scored[0]["accepted"] is False


def test_drivex_mall_accepts_operator_station_with_locality_token() -> None:
    source = {
        "station_type": "EV",
        "station_name": "ZSE DriveX BB OC Europa",
        "station_address": "ZSE Drive Europa, Banska Bystrica, Slovakia",
        "source_name": "svk_zse_drivex_pdf",
        "source_attributes_json": json.dumps(
            {
                "required_place_tokens": ["Europa", "Bystrica"],
                "operator_aliases": ["ZSE Drive", "ZSE DriveX"],
            }
        ),
    }
    candidate = {
        "id": "zse-europa",
        "displayName": {"text": "ZSE Drive Charging Station"},
        "formattedAddress": "Na Troskách 25, 974 04 Banská Bystrica",
        "location": {"latitude": 48.7311, "longitude": 19.1359},
        "types": ["electric_vehicle_charging_station"],
        "primaryType": "electric_vehicle_charging_station",
        "businessStatus": "OPERATIONAL",
    }
    scored = score_candidate(
        source,
        candidate,
        box(16.8, 47.7, 22.7, 49.7),
        trusted_address_source=True,
        require_station_semantics=True,
    )
    assert scored["accepted"] is True


def test_drivex_directional_site_requires_direction_token() -> None:
    source = {
        "station_type": "EV",
        "station_name": "ZSE DriveX TN Slovnaft Chocholná smer Brno",
        "station_address": "ZSE Drive Slovnaft Chocholna smer Brno, Slovakia",
        "source_name": "svk_zse_drivex_pdf",
        "source_attributes_json": json.dumps(
            {
                "required_place_tokens": ["Chocholna", "Brno"],
                "operator_aliases": ["ZSE Drive", "ZSE DriveX"],
            }
        ),
    }
    candidate = {
        "id": "zse-chocholna-undirected",
        "displayName": {"text": "E.ON Drive Charging Station"},
        "formattedAddress": "913 04 Chocholná-Velčice, Slovakia",
        "location": {"latitude": 48.8693, "longitude": 17.9546},
        "types": ["electric_vehicle_charging_station"],
        "primaryType": "electric_vehicle_charging_station",
        "businessStatus": "OPERATIONAL",
    }
    scored = score_candidate(
        source,
        candidate,
        box(16.8, 47.7, 22.7, 49.7),
        trusted_address_source=True,
        require_station_semantics=True,
    )
    assert scored["accepted"] is False


def _smr_eway_source(
    station_id: str,
    station_name: str,
    station_address: str,
    required_place_tokens: list[str],
) -> dict:
    return {
        "station_id": station_id,
        "station_type": "EV",
        "station_name": station_name,
        "station_address": station_address,
        "source_name": "smr_visit_eway",
        "source_attributes_json": json.dumps(
            {"required_place_tokens": required_place_tokens}
        ),
    }


def test_smr_eway_accepts_exact_cached_street_resolution() -> None:
    source = _smr_eway_source(
        "smr-eway-01",
        "E-Way 01 Piazza Enriquez",
        "Piazza Enriquez, Dogana, San Marino",
        ["Dogana", "Piazza Enriquez"],
    )
    candidate = {
        "id": "street",
        "displayName": {"text": "Piazza Enriquez, 1"},
        "formattedAddress": "Piazza Enriquez, 1, 47891 Dogana",
        "location": {"latitude": 43.98, "longitude": 12.49},
        "types": ["street_address"],
    }
    scored = score_candidate(
        source,
        candidate,
        box(12.3, 43.8, 12.6, 44.1),
        trusted_address_source=True,
        require_station_semantics=True,
    )
    assert scored["accepted"] is True
    assert scored["source_specific_rule"] == "smr_eway_exact_street_address"


def test_smr_eway_accepts_named_public_host_without_station_type() -> None:
    source = _smr_eway_source(
        "smr-eway-04",
        "E-Way 04 Multieventi Sport Domus - ingresso principale",
        "Multieventi Sport Domus - ingresso principale, Serravalle, San Marino",
        ["Serravalle", "Multieventi Sport Domus"],
    )
    candidate = {
        "id": "host",
        "displayName": {"text": "Multieventi Sport Domus"},
        "formattedAddress": "Via Rancaglia, 30, 47899",
        "location": {"latitude": 43.97, "longitude": 12.48},
        "types": ["sports_complex"],
        "businessStatus": "OPERATIONAL",
    }
    scored = score_candidate(
        source,
        candidate,
        box(12.3, 43.8, 12.6, 44.1),
        trusted_address_source=True,
        require_station_semantics=True,
    )
    assert scored["accepted"] is True
    assert scored["source_specific_rule"] == "smr_eway_named_public_host"


def test_smr_eway_accepts_exact_parking_code_despite_incidental_lodging_type() -> None:
    source = _smr_eway_source(
        "smr-eway-14",
        "E-Way 14 Via Napoleone Bonaparte - Parcheggio P10",
        "Via Napoleone Bonaparte - Parcheggio P10, Città di San Marino",
        ["Città di San Marino", "Via Napoleone Bonaparte"],
    )
    candidate = {
        "id": "parking",
        "displayName": {"text": "Parking P10"},
        "formattedAddress": "Via Napoleone Bonaparte, 43, Città di San Marino",
        "location": {"latitude": 43.94, "longitude": 12.44},
        "types": ["rv_park", "lodging"],
        "businessStatus": "OPERATIONAL",
    }
    scored = score_candidate(
        source,
        candidate,
        box(12.3, 43.8, 12.6, 44.1),
        trusted_address_source=True,
        require_station_semantics=True,
    )
    assert scored["accepted"] is True
    assert scored["source_specific_rule"] == "smr_eway_parking_code"


def test_smr_eway_rejects_right_operator_in_wrong_named_site() -> None:
    source = _smr_eway_source(
        "smr-eway-03",
        "E-Way 03 Piazza Bertoldi",
        "Piazza Bertoldi, Serravalle, San Marino",
        ["Serravalle", "Piazza Bertoldi"],
    )
    candidate = {
        "id": "wrong-site",
        "displayName": {"text": "E-way Charging Station"},
        "formattedAddress": "Via Coluccio Salutati, 47899 Serravalle",
        "location": {"latitude": 43.97, "longitude": 12.48},
        "types": ["electric_vehicle_charging_station"],
        "businessStatus": "OPERATIONAL",
    }
    scored = score_candidate(
        source,
        candidate,
        box(12.3, 43.8, 12.6, 44.1),
        trusted_address_source=True,
        require_station_semantics=True,
    )
    assert scored["accepted"] is False
    assert scored["source_specific_rule"] == ""


def test_smr_eway_rejects_arbitrary_business_on_unnumbered_road() -> None:
    source = _smr_eway_source(
        "smr-eway-08",
        "E-Way 08 Via Oddone Scarito",
        "Via Oddone Scarito, Borgo Maggiore, San Marino",
        ["Borgo Maggiore", "Via Oddone Scarito"],
    )
    candidate = {
        "id": "wrong-business",
        "displayName": {"text": "Armeria Beccari"},
        "formattedAddress": "Via Oddone Scarito, 10/B, Borgo Maggiore",
        "location": {"latitude": 43.95, "longitude": 12.45},
        "types": ["sporting_goods_store"],
        "businessStatus": "OPERATIONAL",
    }
    scored = score_candidate(
        source,
        candidate,
        box(12.3, 43.8, 12.6, 44.1),
        trusted_address_source=True,
        require_station_semantics=True,
    )
    assert scored["accepted"] is False
    assert scored["source_specific_rule"] == ""


def test_rejects_precise_name_match_outside_country() -> None:
    source = {
        "station_type": "HYD",
        "station_name": "Hiringa Tauriko",
        "station_address": "Tauranga, New Zealand",
    }
    candidate = {
        "id": "place-3",
        "displayName": {"text": "Hiringa Tauriko Hydrogen Refuelling"},
        "formattedAddress": "Sydney, Australia",
        "location": {"latitude": -33.86, "longitude": 151.21},
        "types": ["gas_station"],
        "primaryType": "gas_station",
        "businessStatus": "OPERATIONAL",
    }
    selected, _ = choose_candidate(source, [candidate], box(165, -48, 179, -33))
    assert not selected


def test_accepts_rebranded_fuel_station_on_matching_street() -> None:
    source = {
        "station_type": "PTR",
        "station_name": "Fuel Up Service Station Pte Ltd",
        "station_address": "Vaileka Street, Rakiraki, Fiji",
    }
    candidate = {
        "id": "place-4",
        "displayName": {"text": "Mobil Fuel Station"},
        "formattedAddress": "VAILEKA ST, Vaileka",
        "location": {"latitude": -17.3792, "longitude": 178.1541},
        "types": ["gas_station"],
        "primaryType": "gas_station",
        "businessStatus": "OPERATIONAL",
    }
    selected, _ = choose_candidate(source, [candidate], box(175, -21, 181, -12))
    assert selected["accepted"] is True


def test_residual_pending_groups_clear_rejected_coordinates() -> None:
    row = {
        "country_code": "AUS",
        "station_type": "PTR",
        "source_name": "au_nsw_fuelcheck_history",
        "station_id": "one",
        "station_lon": "151.2",
        "station_lat": "-33.8",
    }
    groups = residual_pending_groups(
        [({"country_code": "AUS"}, row)],
        [{"status": "rejected"}],
    )
    pending = groups[("AUS", "PTR", "au_nsw_fuelcheck_history")][0]
    assert pending["station_lon"] == ""
    assert pending["station_lat"] == ""


def test_residual_pending_groups_write_empty_group_after_success() -> None:
    row = {
        "country_code": "VNM",
        "station_type": "PTR",
        "source_name": "vnm_petrolimex",
        "station_id": "one",
    }
    groups = residual_pending_groups(
        [({"country_code": "VNM"}, row)],
        [{"status": "accepted"}],
    )
    assert groups[("VNM", "PTR", "vnm_petrolimex")] == []


def test_generic_pending_replaces_only_attempted_sources() -> None:
    existing = [
        {
            "country_code": "MYS",
            "station_type": "PTR",
            "station_id": "old-bhp",
            "source_name": "mys_bhpetrol_locator",
        },
        {
            "country_code": "MYS",
            "station_type": "PTR",
            "station_id": "other",
            "source_name": "other_source",
        },
    ]
    jobs = [
        (
            {"country_code": "MYS"},
            {
                "country_code": "MYS",
                "station_type": "PTR",
                "station_id": "new-bhp",
                "source_name": "mys_bhpetrol_locator",
            },
        )
    ]
    rebuilt = rematerialize_generic_pending(
        existing,
        jobs,
        [{"status": "rejected"}],
        "MYS",
        "PTR",
    )
    assert {(row["source_name"], row["station_id"]) for row in rebuilt} == {
        ("other_source", "other"),
        ("mys_bhpetrol_locator", "new-bhp"),
    }


def test_places_output_preserves_unattempted_sources() -> None:
    existing = [
        {
            "country_code": "MMR",
            "station_type": "EV",
            "station_id": "mayangone",
            "source_name": "mmr_mayangone_solar_ev_news",
        },
        {
            "country_code": "MMR",
            "station_type": "EV",
            "station_id": "old-bawgathiri",
            "source_name": "mmr_bawgathiri_ev_news",
        },
    ]
    accepted = [
        {
            "country_code": "MMR",
            "station_type": "EV",
            "station_id": "new-bawgathiri",
            "source_name": "mmr_bawgathiri_ev_news",
        }
    ]
    rebuilt = rematerialize_places_output(
        existing,
        accepted,
        ["mmr_bawgathiri_ev_news"],
    )
    assert {(row["source_name"], row["station_id"]) for row in rebuilt} == {
        ("mmr_mayangone_solar_ev_news", "mayangone"),
        ("mmr_bawgathiri_ev_news", "new-bawgathiri"),
    }
