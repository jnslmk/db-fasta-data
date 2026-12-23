"""Configuration constants and environment loading."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

DEFAULT_SIRI_FM_URL = "https://bahnhof.de/daten/siri-lite/fm.xml"
DEFAULT_NETEX_URL = "https://bahnhof.de/daten/netex"
USER_AGENT = "db-fasta-data/0.1.0 (+https://github.com/db-fasta-data)"

SIRI_FM_TIMEOUT_SECONDS = 60.0
NETEX_TIMEOUT_SECONDS = 300.0
HTTP_MAX_RETRIES = 3
HTTP_RETRY_BACKOFF_SECONDS = 2.0

PARQUET_COMPRESSION = "zstd"
PARQUET_COMPRESSION_LEVEL = 9


@dataclass(frozen=True, slots=True)
class ArchiverConfig:
    """Runtime configuration resolved from environment variables and defaults."""

    siri_fm_url: str = DEFAULT_SIRI_FM_URL
    netex_url: str = DEFAULT_NETEX_URL
    data_dir: Path = Path("data")
    hf_repo_id: str | None = None
    hf_token: str | None = None

    @classmethod
    def from_env(cls) -> ArchiverConfig:
        """Load configuration from process environment variables."""
        return cls(
            siri_fm_url=os.environ.get("SIRI_FM_URL", DEFAULT_SIRI_FM_URL),
            netex_url=os.environ.get("NETEX_URL", DEFAULT_NETEX_URL),
            data_dir=Path(os.environ.get("DATA_DIR", "data")),
            hf_repo_id=os.environ.get("HF_REPO_ID") or None,
            hf_token=os.environ.get("HF_TOKEN") or None,
        )
