"""Fetch and parse OpenStation SIRI-FM XML facility status snapshots."""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import httpx
import pyarrow as pa
from lxml import etree

from db_fasta_data.config import (
    DEFAULT_SIRI_FM_URL,
    HTTP_MAX_RETRIES,
    HTTP_RETRY_BACKOFF_SECONDS,
    SIRI_FM_TIMEOUT_SECONDS,
    USER_AGENT,
)
from db_fasta_data.schemas import RAW_SNAPSHOT_SCHEMA

if TYPE_CHECKING:
    from pathlib import Path

logger = logging.getLogger(__name__)

SIRI_NS = "http://www.siri.org.uk/siri"
SIRI_NS_MAP = {"s": SIRI_NS}
HTTP_RETRYABLE_STATUS = 500


def parse_iso_utc(raw: str | None) -> datetime | None:
    """Parse an ISO-8601 timestamp string into a timezone-aware UTC datetime."""
    if not raw:
        return None
    text = raw.strip()
    if not text:
        return None
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def fetch_siri_fm(
    url: str = DEFAULT_SIRI_FM_URL,
    *,
    client: httpx.Client | None = None,
    timeout: float = SIRI_FM_TIMEOUT_SECONDS,
) -> bytes:
    """Download the live SIRI-FM XML payload with retry on transient errors."""
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/xml, text/xml;q=0.9, */*;q=0.1",
        "Accept-Encoding": "gzip, deflate",
    }
    owns_client = client is None
    active_client = client or httpx.Client(
        follow_redirects=True,
        timeout=timeout,
        headers=headers,
    )
    try:
        last_error: Exception | None = None
        for attempt in range(1, HTTP_MAX_RETRIES + 1):
            try:
                response = active_client.get(url, headers=headers)
                response.raise_for_status()
                payload = response.content
                if not payload:
                    msg = f"Empty SIRI-FM response from {url}"
                    raise ValueError(msg)  # noqa: TRY301
            except (httpx.HTTPError, ValueError) as exc:
                last_error = exc
                is_retryable_status = (
                    isinstance(exc, httpx.HTTPStatusError)
                    and exc.response.status_code < HTTP_RETRYABLE_STATUS
                )
                if is_retryable_status or attempt == HTTP_MAX_RETRIES:
                    raise
                delay = HTTP_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1))
                logger.warning(
                    "SIRI-FM fetch attempt %d/%d failed (%s); retrying in %.1fs",
                    attempt,
                    HTTP_MAX_RETRIES,
                    exc,
                    delay,
                )
                time.sleep(delay)
            else:
                return payload
        msg = f"Failed to fetch SIRI-FM from {url}"
        raise RuntimeError(msg) from last_error
    finally:
        if owns_client:
            active_client.close()


def _child_text(element: etree._Element, xpath: str) -> str | None:
    """Extract stripped text for a SIRI-namespaced child path."""
    found = element.find(xpath, namespaces=SIRI_NS_MAP)
    if found is None or found.text is None:
        return None
    stripped = found.text.strip()
    return stripped or None


def parse_siri_fm(xml_bytes: bytes) -> tuple[datetime, pa.Table]:
    """Parse a SIRI-FM XML payload into a normalized snapshot PyArrow table.

    Returns:
        A tuple of `(response_timestamp_utc, table)` matching `RAW_SNAPSHOT_SCHEMA`.

    Raises:
        ValueError: If the timestamp is missing or no facilities are present.
    """
    parser = etree.XMLParser(resolve_entities=False, no_network=True, huge_tree=True)
    root = etree.fromstring(xml_bytes, parser=parser)

    ts_raw = _child_text(
        root, ".//s:FacilityMonitoringDelivery/s:ResponseTimestamp"
    ) or _child_text(root, ".//s:ServiceDelivery/s:ResponseTimestamp")
    response_ts = parse_iso_utc(ts_raw)
    if response_ts is None:
        msg = "SIRI-FM XML is missing a valid ResponseTimestamp"
        raise ValueError(msg)

    deduped: dict[str, tuple[str, str | None, datetime | None, datetime | None]] = {}
    for condition in root.findall(".//s:FacilityCondition", namespaces=SIRI_NS_MAP):
        facility_id = _child_text(condition, "s:FacilityRef")
        status = _child_text(condition, "s:FacilityStatus/s:Status")
        if not facility_id or not status:
            continue
        description = _child_text(condition, "s:FacilityStatus/s:Description")
        validity_start = parse_iso_utc(
            _child_text(condition, "s:ValidityPeriod/s:StartTime")
        )
        validity_end = parse_iso_utc(
            _child_text(condition, "s:ValidityPeriod/s:EndTime")
        )
        deduped[facility_id] = (status, description, validity_start, validity_end)

    if not deduped:
        msg = "SIRI-FM XML contained zero valid FacilityCondition elements"
        raise ValueError(msg)

    sorted_ids = sorted(deduped)
    table = pa.table(
        {
            "response_timestamp": [response_ts] * len(sorted_ids),
            "facility_id": sorted_ids,
            "status": [deduped[fid][0] for fid in sorted_ids],
            "description": [deduped[fid][1] for fid in sorted_ids],
            "validity_start": [deduped[fid][2] for fid in sorted_ids],
            "validity_end": [deduped[fid][3] for fid in sorted_ids],
        },
        schema=RAW_SNAPSHOT_SCHEMA,
    )
    return response_ts, table


def snapshot_relative_path(response_ts: datetime) -> str:
    """Return the canonical relative Parquet path for a SIRI-FM snapshot timestamp."""
    utc_ts = response_ts.astimezone(UTC)
    stamp = utc_ts.strftime("%Y%m%dT%H%M%SZ")
    return f"raw_data/{utc_ts:%Y}/{utc_ts:%m}/{utc_ts:%d}/siri-fm-{stamp}.parquet"


def parse_siri_fm_file(xml_path: Path) -> tuple[datetime, pa.Table]:
    """Read and parse a local SIRI-FM XML file."""
    return parse_siri_fm(xml_path.read_bytes())
