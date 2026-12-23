"""PyArrow schemas and ZSTD Parquet serialization helpers."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from db_fasta_data.config import PARQUET_COMPRESSION, PARQUET_COMPRESSION_LEVEL

if TYPE_CHECKING:
    from pathlib import Path

UTC_TIMESTAMP = pa.timestamp("us", tz="UTC")

RAW_SNAPSHOT_SCHEMA = pa.schema(
    [
        pa.field("response_timestamp", UTC_TIMESTAMP, nullable=False),
        pa.field("facility_id", pa.string(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("description", pa.string(), nullable=True),
        pa.field("validity_start", UTC_TIMESTAMP, nullable=True),
        pa.field("validity_end", UTC_TIMESTAMP, nullable=True),
    ]
)

FACILITIES_METADATA_SCHEMA = pa.schema(
    [
        pa.field("facility_id", pa.string(), nullable=False),
        pa.field("equipment_number", pa.string(), nullable=True),
        pa.field("facility_type", pa.string(), nullable=False),
        pa.field("facility_name", pa.string(), nullable=True),
        pa.field("station_dhid", pa.string(), nullable=False),
        pa.field("station_eva", pa.string(), nullable=True),
        pa.field("station_number", pa.string(), nullable=True),
        pa.field("station_ril100", pa.string(), nullable=True),
        pa.field("station_name", pa.string(), nullable=True),
        pa.field("station_category", pa.int8(), nullable=True),
        pa.field("federal_state", pa.string(), nullable=True),
        pa.field("town", pa.string(), nullable=True),
        pa.field("postcode", pa.string(), nullable=True),
        pa.field("latitude", pa.float64(), nullable=True),
        pa.field("longitude", pa.float64(), nullable=True),
        pa.field("wheelchair_passable", pa.bool_(), nullable=True),
        pa.field("direction_of_use", pa.string(), nullable=True),
        pa.field("info_url", pa.string(), nullable=True),
        pa.field("netex_publication_timestamp", UTC_TIMESTAMP, nullable=True),
    ]
)

MONTHLY_STATUS_SCHEMA = pa.schema(
    [
        pa.field("facility_id", pa.string(), nullable=False),
        pa.field("equipment_number", pa.string(), nullable=True),
        pa.field("station_dhid", pa.string(), nullable=True),
        pa.field("station_eva", pa.string(), nullable=True),
        pa.field("station_name", pa.string(), nullable=True),
        pa.field("facility_type", pa.string(), nullable=True),
        pa.field("facility_name", pa.string(), nullable=True),
        pa.field("status", pa.string(), nullable=False),
        pa.field("reason", pa.string(), nullable=True),
        pa.field("state_changed_at", UTC_TIMESTAMP, nullable=False),
        pa.field("last_observed_at", UTC_TIMESTAMP, nullable=False),
        pa.field("state_ended_at", UTC_TIMESTAMP, nullable=True),
        pa.field("duration_seconds", pa.int64(), nullable=False),
        pa.field("observation_count", pa.int32(), nullable=False),
        pa.field("validity_start", UTC_TIMESTAMP, nullable=True),
        pa.field("validity_end", UTC_TIMESTAMP, nullable=True),
    ]
)


def write_parquet(table: pa.Table, path: Path) -> Path:
    """Write a PyArrow table atomically as a ZSTD-compressed Parquet file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(f"{path.suffix}.tmp")
    pq.write_table(
        table,
        tmp_path,
        compression=PARQUET_COMPRESSION,
        compression_level=PARQUET_COMPRESSION_LEVEL,
        use_dictionary=True,
    )
    tmp_path.replace(path)
    return path


def read_parquet(path: Path) -> pa.Table:
    """Read a Parquet file into a PyArrow table."""
    return pq.read_table(path)
