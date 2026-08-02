from pipeline_shared.singapore_spc_station_acquisition import parse_spc_station_html


def test_spc_parser_deduplicates_responsive_layout_copies() -> None:
    html = """
    <div><h2>SPC Adam</h2><p><p>31 Adam Road, Singapore 289896</p></p>
    <p>6467-0862</p></div>
    <div><h2>SPC Adam</h2><p>31 Adam Road, Singapore 289896</p></div>
    <div><h2>SPC Admiralty</h2><p>250 Admiralty Road Singapore 739981</p></div>
    """
    rows = parse_spc_station_html(html, "test_run", "run/parsed.csv")
    assert len(rows) == 2
    assert {row["source_record_id"] for row in rows} == {"289896", "739981"}
    assert all(row["source_name"] == "sgp_spc" for row in rows)
