"""HuggingFace Hub dataset upload and download helpers."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from huggingface_hub import HfApi

if TYPE_CHECKING:
    from pathlib import Path

logger = logging.getLogger(__name__)

DATASET_CARD_TEMPLATE = """---
license: cc0-1.0
language:
- de
- en
tags:
- deutsche-bahn
- openstation
- fasta
- accessibility
- elevators
- escalators
- siri-fm
- netex
- parquet
- transport
pretty_name: Deutsche Bahn OpenStation (FaSta) Facility Status
---

# Deutsche Bahn OpenStation (FaSta) Facility Status Archive

Historical archive of Deutsche Bahn station elevator, escalator, and travelator
operational status sourced from DB InfraGO's **OpenStation** open data feeds on
[Mobilithek](https://mobilithek.info/) (**CC0 1.0 Universal**).

## Dataset Structure

- `stations-facilities.parquet`: Static facility & station metadata parsed from
  OpenStation NeTEx (DIID, legacy equipment number, station DHID/EVA/StaDa/RIL100,
  coordinates, facility type).
- `monthly_processed_data/facility-status-YYYY-MM.parquet`: Deduplicated monthly
  operational state intervals (`state_changed_at`, `last_observed_at`,
  `state_ended_at`, `duration_seconds`, `status`, `reason`) joined with station
  metadata for fast rolling uptime analysis.
- `raw_data/YYYY/MM/DD/siri-fm-YYYYMMDDTHHMMSSZ.parquet`: Raw SIRI-FM poll
  snapshots (ZSTD-compressed Parquet).
"""


class HFStorage:
    """Thin wrapper around `huggingface_hub.HfApi` for dataset archiving."""

    def __init__(self, repo_id: str, token: str | None = None) -> None:
        """Initialize the HuggingFace dataset storage client."""
        self.repo_id = repo_id
        self.api = HfApi(token=token)

    def ensure_dataset_repo(self) -> None:
        """Create the public dataset repository on HuggingFace Hub if missing."""
        self.api.create_repo(
            repo_id=self.repo_id,
            repo_type="dataset",
            private=False,
            exist_ok=True,
        )

    def file_exists(self, path_in_repo: str) -> bool:
        """Return True if `path_in_repo` already exists in the dataset repo."""
        return self.api.file_exists(
            repo_id=self.repo_id,
            filename=path_in_repo,
            repo_type="dataset",
        )

    def upload_file(
        self,
        local_path: Path,
        path_in_repo: str,
        *,
        commit_message: str,
    ) -> str:
        """Upload a local Parquet file to the HuggingFace dataset repo."""
        self.ensure_dataset_repo()
        result = self.api.upload_file(
            path_or_fileobj=str(local_path),
            path_in_repo=path_in_repo,
            repo_id=self.repo_id,
            repo_type="dataset",
            commit_message=commit_message,
        )
        logger.info(
            "Uploaded %s -> hf://datasets/%s/%s", local_path, self.repo_id, path_in_repo
        )
        return str(result)

    def ensure_dataset_card(self) -> None:
        """Upload the CC0-1.0 dataset card README.md if not yet present."""
        self.ensure_dataset_repo()
        if self.file_exists("README.md"):
            return
        self.api.upload_file(
            path_or_fileobj=DATASET_CARD_TEMPLATE.encode("utf-8"),
            path_in_repo="README.md",
            repo_id=self.repo_id,
            repo_type="dataset",
            commit_message="docs: add CC0-1.0 dataset card",
        )

    def list_month_snapshots(self, year_month: str) -> list[str]:
        """List all raw SIRI-FM Parquet files for `YYYY-MM` in the dataset repo."""
        year, month = year_month.split("-", maxsplit=1)
        prefix = f"raw_data/{year}/{month}/"
        all_files = self.api.list_repo_files(
            repo_id=self.repo_id,
            repo_type="dataset",
        )
        return sorted(
            path
            for path in all_files
            if path.startswith(prefix) and path.endswith(".parquet")
        )

    def download_file(self, path_in_repo: str, local_dir: Path) -> Path:
        """Download a single file from the dataset repo into `local_dir`."""
        from pathlib import Path as _Path  # noqa: PLC0415

        downloaded = self.api.hf_hub_download(
            repo_id=self.repo_id,
            filename=path_in_repo,
            repo_type="dataset",
            local_dir=str(local_dir),
        )
        return _Path(downloaded)
