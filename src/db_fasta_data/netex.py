"""Streaming download and NeTEx XML parser for OpenStation facility metadata."""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING, Any

import httpx
import pyarrow as pa
from lxml import etree

from db_fasta_data.config import (
    DEFAULT_NETEX_URL,
    HTTP_MAX_RETRIES,
    HTTP_RETRY_BACKOFF_SECONDS,
    NETEX_TIMEOUT_SECONDS,
    USER_AGENT,
)
from db_fasta_data.schemas import FACILITIES_METADATA_SCHEMA
from db_fasta_data.siri_fm import parse_iso_utc

if TYPE_CHECKING:
    from datetime import datetime
    from pathlib import Path

logger = logging.getLogger(__name__)

NETEX_NS = "http://www.netex.org.uk/netex"
NETEX_PREFIX = f"{{{NETEX_NS}}}"
HTTP_RETRYABLE_STATUS = 500

EQUIPMENT_TAG_TO_TYPE: dict[str, str] = {
    f"{NETEX_PREFIX}LiftEquipment": "elevator",
    f"{NETEX_PREFIX}EscalatorEquipment": "escalator",
    f"{NETEX_PREFIX}TravelatorEquipment": "travelator",
}

EQUIPMENT_REF_TAGS: frozenset[str] = frozenset(
    {
        f"{NETEX_PREFIX}LiftEquipmentRef",
        f"{NETEX_PREFIX}EscalatorEquipmentRef",
        f"{NETEX_PREFIX}TravelatorEquipmentRef",
    }
)


def download_netex(
    dest: Path,
    url: str = DEFAULT_NETEX_URL,
    *,
    client: httpx.Client | None = None,
    timeout: float = NETEX_TIMEOUT_SECONDS,
) -> Path:
    """Stream the NeTEx XML publication to disk with retry on transient errors."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest.with_suffix(f"{dest.suffix}.tmp")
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
                bytes_written = 0
                with (
                    active_client.stream("GET", url, headers=headers) as response,
                    tmp_path.open("wb") as handle,
                ):
                    response.raise_for_status()
                    for chunk in response.iter_bytes(chunk_size=1024 * 256):
                        handle.write(chunk)
                        bytes_written += len(chunk)
                if bytes_written == 0:
                    msg = f"Empty NeTEx response from {url}"
                    raise ValueError(msg)  # noqa: TRY301
                tmp_path.replace(dest)
            except (httpx.HTTPError, ValueError) as exc:
                last_error = exc
                tmp_path.unlink(missing_ok=True)
                is_non_retryable = (
                    isinstance(exc, httpx.HTTPStatusError)
                    and exc.response.status_code < HTTP_RETRYABLE_STATUS
                )
                if is_non_retryable or attempt == HTTP_MAX_RETRIES:
                    raise
                delay = HTTP_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1))
                logger.warning(
                    "NeTEx download attempt %d/%d failed (%s); retrying in %.1fs",
                    attempt,
                    HTTP_MAX_RETRIES,
                    exc,
                    delay,
                )
                time.sleep(delay)
            else:
                return dest
        msg = f"Failed to download NeTEx from {url}"
        raise RuntimeError(msg) from last_error
    finally:
        if owns_client:
            active_client.close()


def _direct_text(element: etree._Element | None) -> str | None:
    """Return the element's direct text or nested `<Text>` child without doubling."""
    if element is None:
        return None
    if element.text and element.text.strip():
        return element.text.strip()
    nested = element.find(f"{NETEX_PREFIX}Text")
    if nested is not None and nested.text and nested.text.strip():
        return nested.text.strip()
    return None


def _child_text(parent: etree._Element, tag_name: str) -> str | None:
    """Return stripped text of a direct NeTEx-namespaced child element."""
    return _direct_text(parent.find(f"{NETEX_PREFIX}{tag_name}"))


def _extract_key_list(parent: etree._Element) -> dict[str, str]:
    """Extract `<keyList>/<KeyValue>` pairs into a dictionary."""
    result: dict[str, str] = {}
    key_list = parent.find(f"{NETEX_PREFIX}keyList")
    if key_list is None:
        return result
    for kv in key_list.findall(f"{NETEX_PREFIX}KeyValue"):
        key = _child_text(kv, "Key")
        val = _child_text(kv, "Value")
        if key and val:
            result[key] = val
    return result


def _parse_float(raw: str | None) -> float | None:
    """Parse an optional float string."""
    if not raw:
        return None
    try:
        return float(raw)
    except ValueError:
        return None


def _parse_int(raw: str | None) -> int | None:
    """Parse an optional integer string."""
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _parse_bool(raw: str | None) -> bool | None:
    """Parse an optional XML boolean string."""
    if not raw:
        return None
    lowered = raw.lower()
    if lowered == "true":
        return True
    if lowered == "false":
        return False
    return None


def _extract_location(element: etree._Element) -> tuple[float, float] | None:
    """Extract `(latitude, longitude)` from a Centroid or Location element."""
    loc = element.find(f"{NETEX_PREFIX}Centroid/{NETEX_PREFIX}Location")
    if loc is None:
        loc = element.find(f"{NETEX_PREFIX}Location")
    if loc is None:
        return None
    lat = _parse_float(_child_text(loc, "Latitude"))
    lon = _parse_float(_child_text(loc, "Longitude"))
    if lat is None or lon is None:
        return None
    return (lat, lon)


def _first_descendant_location(
    stop_place: etree._Element,
) -> tuple[float, float] | None:
    """Return the first valid `(latitude, longitude)` anywhere inside a StopPlace."""
    for loc in stop_place.iter(f"{NETEX_PREFIX}Location"):
        lat = _parse_float(_child_text(loc, "Latitude"))
        lon = _parse_float(_child_text(loc, "Longitude"))
        if lat is not None and lon is not None:
            return (lat, lon)
    return None


def _extract_equipment_locations(
    stop_place: etree._Element,
) -> tuple[dict[str, tuple[float, float]], tuple[float, float] | None]:
    """Map equipment DIIDs to `(lat, lon)` from `EquipmentPlace`s and find fallback."""
    equip_coords: dict[str, tuple[float, float]] = {}
    fallback = _extract_location(stop_place)

    for eq_place in stop_place.iter(f"{NETEX_PREFIX}EquipmentPlace"):
        coords = _extract_location(eq_place)
        if coords is None:
            continue
        fallback = fallback or coords
        refs_parent = eq_place.find(f"{NETEX_PREFIX}placeEquipments")
        if refs_parent is None:
            continue
        for ref_el in refs_parent:
            ref_id = ref_el.attrib.get("ref")
            if ref_el.tag in EQUIPMENT_REF_TAGS and ref_id:
                equip_coords.setdefault(ref_id, coords)

    return equip_coords, fallback or _first_descendant_location(stop_place)


def _extract_stop_place_facilities(
    stop_place: etree._Element,
    publication_ts: datetime | None,
) -> list[dict[str, Any]]:
    """Extract all elevator, escalator, and travelator rows from a `StopPlace`."""
    place_equipments = stop_place.find(f"{NETEX_PREFIX}placeEquipments")
    if place_equipments is None:
        return []

    equip_elements = [
        child for child in place_equipments if child.tag in EQUIPMENT_TAG_TO_TYPE
    ]
    if not equip_elements:
        return []

    station_dhid = stop_place.attrib.get("id", "").strip()
    if not station_dhid:
        return []

    keys = _extract_key_list(stop_place)
    station_name = _child_text(stop_place, "Name")
    station_number = _child_text(stop_place, "PrivateCode")
    postal = stop_place.find(f"{NETEX_PREFIX}PostalAddress")
    town = _child_text(postal, "Town") if postal is not None else None
    postcode = _child_text(postal, "PostCode") if postal is not None else None
    station_category = _parse_int(keys.get("DBINFRAGO_STATION_CATEGORY"))
    equip_coords, fallback_coords = _extract_equipment_locations(stop_place)

    rows: list[dict[str, Any]] = []
    for eq in equip_elements:
        facility_id = eq.attrib.get("id", "").strip()
        if not facility_id:
            continue
        coords = equip_coords.get(facility_id) or fallback_coords
        info_link = eq.find(f"{NETEX_PREFIX}infoLinks/{NETEX_PREFIX}InfoLink")
        rows.append(
            {
                "facility_id": facility_id,
                "equipment_number": _child_text(eq, "PrivateCode"),
                "facility_type": EQUIPMENT_TAG_TO_TYPE[eq.tag],
                "facility_name": _child_text(eq, "Name"),
                "station_dhid": station_dhid,
                "station_eva": keys.get("EVA"),
                "station_number": station_number,
                "station_ril100": keys.get("RIL"),
                "station_name": station_name,
                "station_category": station_category,
                "federal_state": keys.get("FEDERAL_STATE"),
                "town": town,
                "postcode": postcode,
                "latitude": coords[0] if coords is not None else None,
                "longitude": coords[1] if coords is not None else None,
                "wheelchair_passable": _parse_bool(
                    _child_text(eq, "WheelchairPassable")
                ),
                "direction_of_use": _child_text(eq, "DirectionOfUse"),
                "info_url": _direct_text(info_link),
                "netex_publication_timestamp": publication_ts,
            }
        )
    return rows


def parse_netex(xml_path: Path) -> tuple[datetime | None, pa.Table]:
    """Stream-parse a NeTEx XML file into a facility metadata PyArrow table.

    Uses `lxml.etree.iterparse` with incremental element clearing to keep memory
    usage low even on the ~300 MB OpenStation NeTEx XML publication.

    Returns:
        A tuple of `(publication_timestamp_utc, table)` matching
        `FACILITIES_METADATA_SCHEMA`.

    Raises:
        ValueError: If no elevator, escalator, or travelator facilities are found.
    """
    publication_ts: datetime | None = None
    facilities_by_id: dict[str, dict[str, Any]] = {}

    pub_ts_tag = f"{NETEX_PREFIX}PublicationTimestamp"
    stop_place_tag = f"{NETEX_PREFIX}StopPlace"

    context = etree.iterparse(
        str(xml_path),
        events=("end",),
        tag=(pub_ts_tag, stop_place_tag),
        resolve_entities=False,
        no_network=True,
        huge_tree=True,
    )
    for _event, elem in context:
        if elem.tag == pub_ts_tag:
            if publication_ts is None:
                publication_ts = parse_iso_utc(elem.text)
        elif elem.tag == stop_place_tag:
            for row in _extract_stop_place_facilities(elem, publication_ts):
                facilities_by_id[row["facility_id"]] = row
            elem.clear()
            while elem.getprevious() is not None:
                parent = elem.getparent()
                if parent is None:
                    break
                del parent[0]

    if not facilities_by_id:
        msg = f"NeTEx XML at {xml_path} contained zero elevator/escalator facilities"
        raise ValueError(msg)

    sorted_rows = sorted(
        facilities_by_id.values(),
        key=lambda r: (str(r["station_dhid"]), str(r["facility_id"])),
    )
    table = pa.Table.from_pylist(sorted_rows, schema=FACILITIES_METADATA_SCHEMA)
    return publication_ts, table
