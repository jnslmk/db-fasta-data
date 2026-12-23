<img src="assets/icon.svg" width="64" height="64" alt="">

# db-fasta-data

GitHub Actions + HuggingFace Hub Parquet archiver for Deutsche Bahn's **OpenStation** (formerly **FaSta**) station elevator, escalator, and travelator operational status, modeled after [`piebro/deutsche-bahn-data`](https://github.com/piebro/deutsche-bahn-data).

## Data Sources (CC0 1.0 Universal)

DB InfraGO publishes OpenStation bulk feeds on **Mobilithek** under **CC0 1.0 Universal (Public Domain)** with no API key required. Both feeds are XML-only (`fm.json` returns `404`; DB InfraGO publishes XML for both standards to stay consistent across SIRI-FM and NeTEx):

| Feed | Recommended Redirect URL | Live Mobilithek Target | Payload Size | Contents |
|---|---|---|---|---|
| **SIRI-FM** (realtime) | `https://bahnhof.de/daten/siri-lite/fm.xml` | `publication/930558234532405248/file/noauth` | ~29 KB gzipped (~1.1 MB XML) | Live status of ~3,150 monitored facilities (`available`, `notAvailable`, `unknown` + reason) |
| **NeTEx** (static) | `https://bahnhof.de/daten/netex` | `publication/879076212433727488/file/noauth` | ~18.9 MB gzipped (~297 MB XML) | Station & equipment metadata (`LiftEquipment`, `EscalatorEquipment`, `TravelatorEquipment`, EVA/DHID/StaDa/RIL100, coordinates) |

Every SIRI-FM `FacilityRef` (`diid:...`) joins 1:1 against NeTEx `StopPlace/placeEquipments/*/@id`.

## Dataset Layout on HuggingFace Hub

All files are written as **ZSTD (level 9)** compressed Parquet:

```text
├── README.md                                          # CC0-1.0 dataset card
├── stations-facilities.parquet                        # Static NeTEx station & facility metadata (~160 KB)
├── latest/
│   └── current-status.parquet                         # Latest SIRI-FM snapshot (~18 KB)
├── raw_data/
│   └── YYYY/MM/DD/
│       └── siri-fm-YYYYMMDDTHHMMSSZ.parquet           # Individual SIRI-FM poll snapshots (~18 KB each)
└── monthly_processed_data/
    └── facility-status-YYYY-MM.parquet                # Deduplicated monthly state intervals joined with metadata
```

### `monthly_processed_data/facility-status-YYYY-MM.parquet` Schema

Consecutive identical `(status, reason, validity_start, validity_end)` snapshots per `facility_id` are collapsed into contiguous state intervals:

| Column | Type | Description |
|---|---|---|
| `facility_id` | `string` | OpenStation DIID (`diid:...`) |
| `equipment_number` | `string` | Legacy DB FaSta equipment number (e.g. `10971135`) |
| `station_dhid` | `string` | Station DHID (`dhid:de:...`) |
| `station_eva` | `string` | Station EVA number (e.g. `8010007`) |
| `station_name` | `string` | Station name (e.g. `Arnstadt Hbf`) |
| `facility_type` | `string` | `elevator`, `escalator`, or `travelator` |
| `facility_name` | `string` | Facility location description (e.g. `zu Gleis 2/3`) |
| `status` | `string` | Operational state (`available`, `notAvailable`, `unknown`) |
| `reason` | `string` | SIRI-FM description (`available`, `not available`, `under construction`, `under maintenance`, `not monitored`, ...) |
| `state_changed_at` | `timestamp[us, UTC]` | First snapshot timestamp in this contiguous state |
| `last_observed_at` | `timestamp[us, UTC]` | Last snapshot timestamp in this contiguous state |
| `state_ended_at` | `timestamp[us, UTC]` | Timestamp of the next state transition (`null` if still active) |
| `duration_seconds` | `int64` | Seconds from `state_changed_at` to `state_ended_at` (or `last_observed_at` when open) |
| `observation_count` | `int32` | Number of raw poll snapshots collapsed into this interval |
| `validity_start` | `timestamp[us, UTC]` | Optional SIRI-FM `ValidityPeriod/StartTime` |
| `validity_end` | `timestamp[us, UTC]` | Optional SIRI-FM `ValidityPeriod/EndTime` |

### Example: Rolling Uptime Query with DuckDB

```sql
SELECT
  station_eva,
  station_name,
  facility_type,
  ROUND(
    100.0 * SUM(CASE WHEN status = 'available' THEN duration_seconds ELSE 0 END)
    / NULLIF(SUM(CASE WHEN status IN ('available', 'notAvailable') THEN duration_seconds ELSE 0 END), 0),
    2
  ) AS uptime_pct
FROM 'monthly_processed_data/facility-status-2026-12.parquet'
GROUP BY station_eva, station_name, facility_type
ORDER BY uptime_pct ASC;
```

## Local Usage

Requires [`uv`](https://docs.astral.sh/uv/) and Python `>=3.11`.

```bash
# Install dependencies (including lint & test groups)
uv sync --locked --all-groups

# Dry-run: fetch live SIRI-FM snapshot into ./data
uv run --locked db-fasta-data poll --data-dir ./data

# Dry-run: stream-download & parse live NeTEx XML (~297 MB) into ./data/stations-facilities.parquet
uv run --locked db-fasta-data metadata --data-dir ./data

# Compact local raw snapshots for a month into ./data/monthly_processed_data/
uv run --locked db-fasta-data compact --month "$(date -u +%Y-%m)" --data-dir ./data
```

### Quality Checks

```bash
uv run --locked ruff format --check .
uv run --locked ruff check .
uv run --locked ty check
uv run --locked pytest
```

## Setup (GitHub Actions + HuggingFace Hub)

1. **Create a GitHub repository** and push this repo:
   ```bash
   git remote add origin git@github.com:<your-user>/db-fasta-data.git
   git push -u origin main
   ```
2. **Create a public HuggingFace dataset repository** (e.g. `<your-user>/db-fasta-data`) or let the first workflow run create it automatically under CC0 1.0.
3. **Create a HuggingFace Access Token** with **Write** permission to that dataset repo at <https://huggingface.co/settings/tokens>.
4. **Configure GitHub Actions secrets & variables** (`Settings → Secrets and variables → Actions`):
   - **Secret** `HF_TOKEN`: your HuggingFace write token (`hf_...`).
   - **Variable** `HF_REPO_ID`: target dataset ID (e.g. `<your-user>/db-fasta-data`).
5. **Automated workflows** in `.github/workflows/`:
   - `poll-siri-fm.yml`: Polls SIRI-FM every 30 minutes (`11,41 * * * *`), skips duplicates if `ResponseTimestamp` hasn't changed, and uploads to `raw_data/YYYY/MM/DD/` + `latest/current-status.parquet`.
   - `refresh-netex.yml`: Refreshes `stations-facilities.parquet` daily at `04:23 UTC`.
   - `compact-monthly.yml`: Rebuilds `monthly_processed_data/facility-status-YYYY-MM.parquet` daily at `05:17 UTC` (and finalizes the prior month on the 1st/2nd of each month). Supports manual backfill via `workflow_dispatch` with a `month` input.
   - `ci.yml`: Runs `ruff`, `ty`, and `pytest` on every push and PR.

## License

Code and archived OpenStation data are published under **CC0 1.0 Universal**.
