"""Compact raw SIRI-FM snapshots into deduplicated monthly state intervals."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pyarrow as pa

from db_fasta_data.schemas import MONTHLY_STATUS_SCHEMA

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime


@dataclass(frozen=True, slots=True)
class _Observation:
    response_timestamp: datetime
    status: str
    description: str | None
    validity_start: datetime | None
    validity_end: datetime | None


def _build_metadata_lookup(
    metadata_table: pa.Table | None,
) -> dict[str, dict[str, Any]]:
    """Index `stations-facilities` metadata rows by `facility_id`."""
    if metadata_table is None or metadata_table.num_rows == 0:
        return {}
    lookup: dict[str, dict[str, Any]] = {}
    for row in metadata_table.to_pylist():
        fid = row["facility_id"]
        if fid:
            lookup[fid] = row
    return lookup


def compact_snapshots(
    snapshot_tables: Sequence[pa.Table],
    metadata_table: pa.Table | None = None,
) -> pa.Table:
    """Deduplicate raw SIRI-FM snapshots into contiguous state-change intervals.

    Consecutive snapshots for the same `facility_id` with identical
    `(status, description, validity_start, validity_end)` are collapsed into a
    single interval row tracking:

    - `state_changed_at`: first snapshot timestamp in the interval
    - `last_observed_at`: last snapshot timestamp in the interval
    - `state_ended_at`: first snapshot timestamp of the next state (or `None`)
    - `duration_seconds`: elapsed seconds from `state_changed_at` to
      `state_ended_at` (when closed) or `last_observed_at` (when still open)
    - `observation_count`: number of poll snapshots collapsed into this interval

    Station and facility metadata from `metadata_table` are left-joined when
    provided.
    """
    if not snapshot_tables:
        return pa.Table.from_pylist([], schema=MONTHLY_STATUS_SCHEMA)

    # Deduplicate (facility_id, response_timestamp) pairs across all inputs.
    by_facility: dict[str, dict[datetime, _Observation]] = defaultdict(dict)
    for table in snapshot_tables:
        if table.num_rows == 0:
            continue
        for row in table.to_pylist():
            ts: datetime = row["response_timestamp"]
            fid: str = row["facility_id"]
            by_facility[fid][ts] = _Observation(
                response_timestamp=ts,
                status=row["status"],
                description=row["description"],
                validity_start=row["validity_start"],
                validity_end=row["validity_end"],
            )

    metadata_lookup = _build_metadata_lookup(metadata_table)
    output_rows: list[dict[str, Any]] = []

    for fid in sorted(by_facility):
        observations = [by_facility[fid][ts] for ts in sorted(by_facility[fid])]
        meta = metadata_lookup.get(fid, {})

        # Group consecutive observations with identical state tuple.
        runs: list[list[_Observation]] = []
        for obs in observations:
            state_key = (
                obs.status,
                obs.description,
                obs.validity_start,
                obs.validity_end,
            )
            if runs:
                prev = runs[-1][0]
                prev_key = (
                    prev.status,
                    prev.description,
                    prev.validity_start,
                    prev.validity_end,
                )
                if state_key == prev_key:
                    runs[-1].append(obs)
                    continue
            runs.append([obs])

        for idx, run in enumerate(runs):
            first = run[0]
            last = run[-1]
            state_ended_at = (
                runs[idx + 1][0].response_timestamp if idx + 1 < len(runs) else None
            )
            end_ref = state_ended_at or last.response_timestamp
            duration_seconds = max(
                0, int((end_ref - first.response_timestamp).total_seconds())
            )
            output_rows.append(
                {
                    "facility_id": fid,
                    "equipment_number": meta.get("equipment_number"),
                    "station_dhid": meta.get("station_dhid"),
                    "station_eva": meta.get("station_eva"),
                    "station_name": meta.get("station_name"),
                    "facility_type": meta.get("facility_type"),
                    "facility_name": meta.get("facility_name"),
                    "status": first.status,
                    "reason": first.description,
                    "state_changed_at": first.response_timestamp,
                    "last_observed_at": last.response_timestamp,
                    "state_ended_at": state_ended_at,
                    "duration_seconds": duration_seconds,
                    "observation_count": len(run),
                    "validity_start": first.validity_start,
                    "validity_end": first.validity_end,
                }
            )

    return pa.Table.from_pylist(output_rows, schema=MONTHLY_STATUS_SCHEMA)


def monthly_relative_path(year_month: str) -> str:
    """Return the canonical relative Parquet path for a compacted month."""
    return f"monthly_processed_data/facility-status-{year_month}.parquet"
