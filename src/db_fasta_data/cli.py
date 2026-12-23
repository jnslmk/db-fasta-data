"""Command-line interface for polling, metadata refresh, and compaction."""

from __future__ import annotations

import argparse
import logging
import re
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from db_fasta_data.compact import compact_snapshots, monthly_relative_path
from db_fasta_data.config import ArchiverConfig
from db_fasta_data.hf_storage import HFStorage
from db_fasta_data.netex import download_netex, parse_netex
from db_fasta_data.schemas import read_parquet, write_parquet
from db_fasta_data.siri_fm import (
    fetch_siri_fm,
    parse_siri_fm,
    parse_siri_fm_file,
    snapshot_relative_path,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

YEAR_MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
METADATA_FILENAME = "stations-facilities.parquet"
LATEST_STATUS_RELPATH = "latest/current-status.parquet"


def _require_hf_storage(
    config: ArchiverConfig, repo_id_override: str | None
) -> HFStorage:
    """Resolve HuggingFace storage credentials or fail with a clear error."""
    repo_id = repo_id_override or config.hf_repo_id
    if not repo_id:
        msg = (
            "HF_REPO_ID environment variable or --hf-repo-id is required "
            "for HuggingFace operations"
        )
        raise ValueError(msg)
    return HFStorage(repo_id=repo_id, token=config.hf_token)


def cmd_poll(args: argparse.Namespace, config: ArchiverConfig) -> int:
    """Poll SIRI-FM, write a ZSTD Parquet snapshot, and optionally upload."""
    if args.siri_file:
        response_ts, table = parse_siri_fm_file(Path(args.siri_file))
    else:
        url = args.siri_url or config.siri_fm_url
        xml_bytes = fetch_siri_fm(url)
        response_ts, table = parse_siri_fm(xml_bytes)

    rel_path = snapshot_relative_path(response_ts)
    data_dir = Path(args.data_dir) if args.data_dir else config.data_dir
    out_path = write_parquet(table, data_dir / rel_path)
    latest_path = write_parquet(table, data_dir / LATEST_STATUS_RELPATH)

    logger.info(
        "Archived SIRI-FM snapshot %s (%d facilities) -> %s (%d bytes)",
        response_ts.isoformat(),
        table.num_rows,
        out_path,
        out_path.stat().st_size,
    )

    if args.upload:
        storage = _require_hf_storage(config, args.hf_repo_id)
        storage.ensure_dataset_card()
        if storage.file_exists(rel_path):
            logger.info(
                "Snapshot %s already exists on HuggingFace; skipping upload", rel_path
            )
        else:
            ts_label = f"{response_ts:%Y-%m-%dT%H:%M:%SZ}"
            storage.upload_file(
                out_path,
                rel_path,
                commit_message=f"data(siri-fm): add snapshot {ts_label}",
            )
            storage.upload_file(
                latest_path,
                LATEST_STATUS_RELPATH,
                commit_message=f"data(siri-fm): update latest snapshot {ts_label}",
            )
    return 0


def cmd_metadata(args: argparse.Namespace, config: ArchiverConfig) -> int:
    """Refresh stations-facilities.parquet from OpenStation NeTEx XML."""
    data_dir = Path(args.data_dir) if args.data_dir else config.data_dir
    out_path = data_dir / METADATA_FILENAME

    if args.netex_file:
        pub_ts, table = parse_netex(Path(args.netex_file))
    else:
        url = args.netex_url or config.netex_url
        with tempfile.TemporaryDirectory(prefix="db-fasta-netex-") as tmp_dir:
            xml_path = download_netex(Path(tmp_dir) / "netex.xml", url=url)
            pub_ts, table = parse_netex(xml_path)

    write_parquet(table, out_path)
    logger.info(
        "Parsed NeTEx metadata (published=%s, %d facilities) -> %s (%d bytes)",
        pub_ts.isoformat() if pub_ts else "unknown",
        table.num_rows,
        out_path,
        out_path.stat().st_size,
    )

    if args.upload:
        storage = _require_hf_storage(config, args.hf_repo_id)
        storage.ensure_dataset_card()
        stamp = (
            pub_ts.strftime("%Y-%m-%d")
            if pub_ts
            else datetime.now(UTC).strftime("%Y-%m-%d")
        )
        storage.upload_file(
            out_path,
            METADATA_FILENAME,
            commit_message=f"data(netex): refresh metadata ({stamp})",
        )
    return 0


def cmd_compact(args: argparse.Namespace, config: ArchiverConfig) -> int:
    """Compact raw SIRI-FM snapshots for a month into deduplicated state intervals."""
    year_month: str = args.month
    if not YEAR_MONTH_RE.match(year_month):
        msg = f"Invalid --month {year_month!r}; expected YYYY-MM"
        raise ValueError(msg)

    data_dir = Path(args.data_dir) if args.data_dir else config.data_dir
    year, month = year_month.split("-", maxsplit=1)
    storage = (
        _require_hf_storage(config, args.hf_repo_id)
        if (args.from_hf or args.upload)
        else None
    )

    snapshot_paths: list[Path] = []
    metadata_path = data_dir / METADATA_FILENAME

    if args.from_hf:
        if storage is None:  # pragma: no cover - guarded above
            msg = "HuggingFace storage is required with --from-hf"
            raise ValueError(msg)
        remote_snapshots = storage.list_month_snapshots(year_month)
        logger.info(
            "Found %d remote snapshots for %s", len(remote_snapshots), year_month
        )
        snapshot_paths.extend(
            storage.download_file(remote_path, data_dir)
            for remote_path in remote_snapshots
        )
        if storage.file_exists(METADATA_FILENAME):
            metadata_path = storage.download_file(METADATA_FILENAME, data_dir)
    else:
        month_dir = data_dir / "raw_data" / year / month
        if month_dir.exists():
            snapshot_paths = sorted(month_dir.rglob("*.parquet"))

    if not snapshot_paths:
        logger.warning("No raw snapshots found for %s; nothing to compact", year_month)
        return 0

    snapshot_tables = [read_parquet(path) for path in snapshot_paths]
    metadata_table = read_parquet(metadata_path) if metadata_path.exists() else None
    compacted = compact_snapshots(snapshot_tables, metadata_table=metadata_table)

    rel_path = monthly_relative_path(year_month)
    out_path = write_parquet(compacted, data_dir / rel_path)
    logger.info(
        "Compacted %d snapshots into %d state intervals for %s -> %s (%d bytes)",
        len(snapshot_paths),
        compacted.num_rows,
        year_month,
        out_path,
        out_path.stat().st_size,
    )

    if args.upload and storage is not None:
        storage.ensure_dataset_card()
        storage.upload_file(
            out_path,
            rel_path,
            commit_message=f"data(compact): update facility-status-{year_month}",
        )
    return 0


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="db-fasta-data",
        description=(
            "Archive Deutsche Bahn OpenStation (FaSta) facility status into Parquet."
        ),
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Logging verbosity (default: INFO).",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    poll_parser = subparsers.add_parser(
        "poll", help="Fetch a SIRI-FM status snapshot and write Parquet."
    )
    poll_parser.add_argument("--data-dir", help="Output data directory.")
    poll_parser.add_argument("--siri-url", help="Override SIRI-FM XML endpoint URL.")
    poll_parser.add_argument(
        "--siri-file", help="Parse a local SIRI-FM XML file instead of fetching."
    )
    poll_parser.add_argument(
        "--upload", action="store_true", help="Upload snapshot to HuggingFace Hub."
    )
    poll_parser.add_argument("--hf-repo-id", help="Override HF_REPO_ID.")

    meta_parser = subparsers.add_parser(
        "metadata",
        help="Fetch OpenStation NeTEx XML and build stations-facilities.parquet.",
    )
    meta_parser.add_argument("--data-dir", help="Output data directory.")
    meta_parser.add_argument("--netex-url", help="Override NeTEx XML endpoint URL.")
    meta_parser.add_argument(
        "--netex-file", help="Parse a local NeTEx XML file instead of downloading."
    )
    meta_parser.add_argument(
        "--upload", action="store_true", help="Upload metadata to HuggingFace Hub."
    )
    meta_parser.add_argument("--hf-repo-id", help="Override HF_REPO_ID.")

    compact_parser = subparsers.add_parser(
        "compact",
        help="Compact raw monthly snapshots into deduplicated state intervals.",
    )
    compact_parser.add_argument(
        "--month",
        default=datetime.now(UTC).strftime("%Y-%m"),
        help="Target month in YYYY-MM format (default: current UTC month).",
    )
    compact_parser.add_argument("--data-dir", help="Local data/cache directory.")
    compact_parser.add_argument(
        "--from-hf",
        action="store_true",
        help="Download raw snapshots and metadata for the month from HuggingFace Hub.",
    )
    compact_parser.add_argument(
        "--upload",
        action="store_true",
        help="Upload compacted Parquet to HuggingFace Hub.",
    )
    compact_parser.add_argument("--hf-repo-id", help="Override HF_REPO_ID.")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point."""
    parser = build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    config = ArchiverConfig.from_env()

    if args.command == "poll":
        return cmd_poll(args, config)
    if args.command == "metadata":
        return cmd_metadata(args, config)
    if args.command == "compact":
        return cmd_compact(args, config)
    parser.error(f"Unknown command: {args.command}")
    return 2  # pragma: no cover


if __name__ == "__main__":
    sys.exit(main())
