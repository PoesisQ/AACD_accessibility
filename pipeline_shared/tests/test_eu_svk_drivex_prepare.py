from pipeline_shared.eu_svk_drivex_prepare import (
    EXPECTED_SITES,
    parse_equipment_counts,
)


def test_drivex_parser_groups_equipment_into_physical_sites() -> None:
    lines = []
    for site_name, spec in EXPECTED_SITES.items():
        if site_name.endswith(" HDV"):
            lines.append(site_name)
        else:
            lines.extend(
                "{} Ultra {}".format(site_name, index)
                for index in range(1, int(spec["equipment_count"]) + 1)
            )

    counts = parse_equipment_counts("\n".join(lines))

    assert len(counts) == 14
    assert sum(counts.values()) == 44
