"""Tests for SIRI-FM fetching and XML parsing."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from db_fasta_data.siri_fm import (
    fetch_siri_fm,
    parse_siri_fm,
    parse_siri_fm_file,
    snapshot_relative_path,
)

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "siri_fm_sample.xml"


def test_parse_siri_fm_fixture() -> None:
    """Parse captured SIRI-FM fixture into normalized PyArrow table."""
    ts, table = parse_siri_fm_file(FIXTURE_PATH)

    assert ts == datetime(2026, 12, 23, 19, 12, 6, tzinfo=UTC)
    assert table.num_rows == 3

    rows = {row["facility_id"]: row for row in table.to_pylist()}
    lift = rows["diid:02aeed9c-f8a3-1fd0-b5e1-9b37c57ec000"]
    assert lift["status"] == "available"
    assert lift["description"] == "available"
    assert lift["validity_start"] is None

    esc = rows["diid:02b2be0f-c1da-1eef-a490-b3fde7d2d7ae"]
    assert esc["status"] == "notAvailable"
    assert esc["description"] == "under construction"
    assert esc["validity_start"] == datetime(2026, 12, 20, 6, 0, 0, tzinfo=UTC)
    assert esc["validity_end"] == datetime(2026, 12, 30, 18, 0, 0, tzinfo=UTC)

    trav = rows["diid:02b2be0f-c1da-1eef-a490-d36ed274d7ae"]
    assert trav["status"] == "unknown"
    assert trav["description"] == "not monitored"


def test_parse_siri_fm_errors_on_empty_or_missing_timestamp() -> None:
    """Fail loudly if timestamp or facilities are missing."""
    no_ts = b'<Siri xmlns="http://www.siri.org.uk/siri"><ServiceDelivery/></Siri>'
    with pytest.raises(ValueError, match="ResponseTimestamp"):
        parse_siri_fm(no_ts)

    no_fac = (
        b'<Siri xmlns="http://www.siri.org.uk/siri"><ServiceDelivery>'
        b"<ResponseTimestamp>2026-12-23T19:12:06Z</ResponseTimestamp>"
        b"</ServiceDelivery></Siri>"
    )
    with pytest.raises(ValueError, match="zero valid FacilityCondition"):
        parse_siri_fm(no_fac)


def test_snapshot_relative_path() -> None:
    """Snapshot path is partitioned by UTC YYYY/MM/DD."""
    ts = datetime(2026, 12, 23, 19, 12, 6, tzinfo=UTC)
    assert (
        snapshot_relative_path(ts)
        == "raw_data/2026/12/23/siri-fm-20261223T191206Z.parquet"
    )


def test_fetch_siri_fm_retries_and_succeeds() -> None:
    """Retry transient 503 responses and return payload bytes."""
    attempts = {"count": 0}
    sample_bytes = FIXTURE_PATH.read_bytes()

    def handler(_request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        if attempts["count"] == 1:
            return httpx.Response(503, text="Service Unavailable")
        return httpx.Response(200, content=sample_bytes)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        data = fetch_siri_fm("https://example.test/fm.xml", client=client)

    assert attempts["count"] == 2
    assert data == sample_bytes


def test_fetch_siri_fm_does_not_retry_404() -> None:
    """Fail immediately on 4xx client errors."""
    attempts = {"count": 0}

    def handler(_request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        return httpx.Response(404, text="Not Found")

    with (
        httpx.Client(transport=httpx.MockTransport(handler)) as client,
        pytest.raises(httpx.HTTPStatusError),
    ):
        fetch_siri_fm("https://example.test/fm.xml", client=client)

    assert attempts["count"] == 1
