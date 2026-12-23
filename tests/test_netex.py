"""Tests for NeTEx XML streaming download and parsing."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from db_fasta_data.netex import download_netex, parse_netex

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "netex_sample.xml"


def test_parse_netex_fixture() -> None:
    """Parse captured NeTEx fixture with elevators, escalators, and travelators."""
    pub_ts, table = parse_netex(FIXTURE_PATH)

    assert pub_ts == datetime(2026, 12, 23, 2, 19, 33, 349000, tzinfo=UTC)
    assert table.num_rows == 3

    rows = {row["facility_id"]: row for row in table.to_pylist()}

    lift = rows["diid:02aeed9c-f8a3-1fd0-b5e1-9b37c57ec000"]
    assert lift["facility_type"] == "elevator"
    assert lift["equipment_number"] == "10971135"
    assert lift["facility_name"] == "zu Gleis 2/3"
    assert lift["station_dhid"] == "dhid:de:16070:8010007:EdB"
    assert lift["station_eva"] == "8010007"
    assert lift["station_number"] == "180"
    assert lift["station_ril100"] == "UA"
    assert lift["station_name"] == "Arnstadt Hbf"
    assert lift["station_category"] == 4
    assert lift["federal_state"] == "DE-TH"
    assert lift["town"] == "Arnstadt"
    assert lift["postcode"] == "99310"
    assert lift["latitude"] == pytest.approx(50.84196822)
    assert lift["longitude"] == pytest.approx(10.94805927)
    assert lift["wheelchair_passable"] is True
    assert lift["direction_of_use"] == "both"
    assert lift["info_url"] == "https://www.bahnhof.de/id/180/aufzuege"

    # Escalator has no dedicated EquipmentPlace, so it falls back to StopPlace location.
    esc = rows["diid:02b2be0f-c1da-1eef-a490-b3fde7d2d7ae"]
    assert esc["facility_type"] == "escalator"
    assert esc["latitude"] == pytest.approx(50.84196822)

    trav = rows["diid:02b2be0f-c1da-1eef-a490-d36ed274d7ae"]
    assert trav["facility_type"] == "travelator"
    assert trav["station_name"] == "Saarbrücken Hbf"
    assert trav["latitude"] == pytest.approx(49.2411)
    assert trav["longitude"] == pytest.approx(6.9909)


def test_parse_netex_empty_raises(tmp_path: Path) -> None:
    """Fail loudly if NeTEx XML has no elevator/escalator facilities."""
    empty_xml = tmp_path / "empty.xml"
    empty_xml.write_text(
        '<PublicationDelivery xmlns="http://www.netex.org.uk/netex"/>',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="zero elevator/escalator"):
        parse_netex(empty_xml)


def test_download_netex_streams_to_disk(tmp_path: Path) -> None:
    """Stream NeTEx payload to disk atomically."""
    sample_bytes = FIXTURE_PATH.read_bytes()

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=sample_bytes)

    dest = tmp_path / "netex.xml"
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        written = download_netex(dest, url="https://example.test/netex", client=client)

    assert written == dest
    assert dest.read_bytes() == sample_bytes
