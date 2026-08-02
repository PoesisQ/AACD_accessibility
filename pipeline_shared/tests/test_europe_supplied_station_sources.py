from pipeline_shared.europe_supplied_station_sources import (
    pol_eipa_station_id,
)


def test_pol_eipa_station_id_namespaces_provider_local_integer() -> None:
    assert pol_eipa_station_id(130858) == "pol_eipa_130858"
