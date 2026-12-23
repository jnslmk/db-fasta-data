"""End-to-end CLI and mocked HuggingFace storage tests."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from db_fasta_data.cli import main
from db_fasta_data.schemas import read_parquet

FIXTURES_DIR = Path(__file__).parent / "fixtures"


def test_cli_local_pipeline_poll_metadata_compact(tmp_path: Path) -> None:
    """Run poll, metadata, and compact locally using captured fixtures."""
    siri_fixture = str(FIXTURES_DIR / "siri_fm_sample.xml")
    netex_fixture = str(FIXTURES_DIR / "netex_sample.xml")
    data_dir = str(tmp_path)

    assert main(["poll", "--data-dir", data_dir, "--siri-file", siri_fixture]) == 0
    assert (
        main(["metadata", "--data-dir", data_dir, "--netex-file", netex_fixture]) == 0
    )
    assert main(["compact", "--month", "2026-12", "--data-dir", data_dir]) == 0

    raw_parquet = (
        tmp_path
        / "raw_data"
        / "2026"
        / "12"
        / "23"
        / "siri-fm-20261223T191206Z.parquet"
    )
    meta_parquet = tmp_path / "stations-facilities.parquet"
    monthly_parquet = (
        tmp_path / "monthly_processed_data" / "facility-status-2026-12.parquet"
    )

    assert raw_parquet.exists()
    assert meta_parquet.exists()
    assert monthly_parquet.exists()

    monthly_table = read_parquet(monthly_parquet)
    assert monthly_table.num_rows == 3
    names = {row["station_name"] for row in monthly_table.to_pylist()}
    assert names == {"Arnstadt Hbf", "Saarbrücken Hbf"}


def test_cli_poll_upload_skips_duplicate_on_hf(tmp_path: Path) -> None:
    """Skip uploading raw snapshot when exact timestamp already exists on HF."""
    siri_fixture = str(FIXTURES_DIR / "siri_fm_sample.xml")
    mock_api = MagicMock()
    mock_api.file_exists.return_value = True

    with patch("db_fasta_data.hf_storage.HfApi", return_value=mock_api):
        rc = main(
            [
                "poll",
                "--data-dir",
                str(tmp_path),
                "--siri-file",
                siri_fixture,
                "--upload",
                "--hf-repo-id",
                "org/db-fasta-data",
            ]
        )

    assert rc == 0
    mock_api.upload_file.assert_not_called()


def test_cli_compact_invalid_month_raises(tmp_path: Path) -> None:
    """Reject malformed --month arguments."""
    with pytest.raises(ValueError, match="Invalid --month"):
        main(["compact", "--month", "2026-13", "--data-dir", str(tmp_path)])
