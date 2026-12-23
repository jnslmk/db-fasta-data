"""Tests for monthly snapshot deduplication and state-interval compaction."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa

from db_fasta_data.compact import compact_snapshots, monthly_relative_path
from db_fasta_data.netex import parse_netex
from db_fasta_data.schemas import RAW_SNAPSHOT_SCHEMA

NETEX_FIXTURE = Path(__file__).parent / "fixtures" / "netex_sample.xml"


def _make_snapshot(
    ts: datetime,
    entries: list[tuple[str, str, str | None]],
) -> pa.Table:
    return pa.table(
        {
            "response_timestamp": [ts] * len(entries),
            "facility_id": [e[0] for e in entries],
            "status": [e[1] for e in entries],
            "description": [e[2] for e in entries],
            "validity_start": [None] * len(entries),
            "validity_end": [None] * len(entries),
        },
        schema=RAW_SNAPSHOT_SCHEMA,
    )


def test_compact_snapshots_merges_intervals_and_joins_metadata() -> None:
    """Collapse consecutive identical states and compute exact outage durations."""
    fid = "diid:02aeed9c-f8a3-1fd0-b5e1-9b37c57ec000"
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 1, 0, 30, tzinfo=UTC)
    t2 = datetime(2026, 12, 1, 1, 0, tzinfo=UTC)
    t3 = datetime(2026, 12, 1, 2, 0, tzinfo=UTC)
    t4 = datetime(2026, 12, 1, 3, 0, tzinfo=UTC)

    # Deliberately pass out-of-order and duplicate timestamps.
    snaps = [
        _make_snapshot(t1, [(fid, "available", "available")]),
        _make_snapshot(t0, [(fid, "available", "available")]),
        _make_snapshot(t0, [(fid, "available", "available")]),
        _make_snapshot(t2, [(fid, "notAvailable", "under maintenance")]),
        _make_snapshot(t3, [(fid, "notAvailable", "under maintenance")]),
        _make_snapshot(t4, [(fid, "available", "available")]),
    ]
    _, metadata = parse_netex(NETEX_FIXTURE)

    compacted = compact_snapshots(snaps, metadata_table=metadata)
    assert compacted.num_rows == 3

    rows = compacted.to_pylist()
    # Interval 1: available from t0 to t2 (2 observations: t0, t1)
    assert rows[0]["status"] == "available"
    assert rows[0]["state_changed_at"] == t0
    assert rows[0]["last_observed_at"] == t1
    assert rows[0]["state_ended_at"] == t2
    assert rows[0]["duration_seconds"] == 3600
    assert rows[0]["observation_count"] == 2
    assert rows[0]["station_name"] == "Arnstadt Hbf"
    assert rows[0]["station_eva"] == "8010007"
    assert rows[0]["facility_type"] == "elevator"
    assert rows[0]["equipment_number"] == "10971135"

    # Interval 2: outage from t2 to t4 (2 observations: t2, t3)
    assert rows[1]["status"] == "notAvailable"
    assert rows[1]["reason"] == "under maintenance"
    assert rows[1]["state_changed_at"] == t2
    assert rows[1]["last_observed_at"] == t3
    assert rows[1]["state_ended_at"] == t4
    assert rows[1]["duration_seconds"] == 7200
    assert rows[1]["observation_count"] == 2

    # Interval 3: recovered at t4 (open interval)
    assert rows[2]["status"] == "available"
    assert rows[2]["state_changed_at"] == t4
    assert rows[2]["last_observed_at"] == t4
    assert rows[2]["state_ended_at"] is None
    assert rows[2]["duration_seconds"] == 0
    assert rows[2]["observation_count"] == 1


def test_compact_snapshots_empty_input() -> None:
    """Return an empty table with MONTHLY_STATUS_SCHEMA for empty input."""
    compacted = compact_snapshots([])
    assert compacted.num_rows == 0
    assert "duration_seconds" in compacted.column_names


def test_monthly_relative_path() -> None:
    """Monthly output matches piebro/deutsche-bahn-data layout."""
    assert (
        monthly_relative_path("2026-12")
        == "monthly_processed_data/facility-status-2026-12.parquet"
    )
