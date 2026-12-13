# Bicing Pipeline: Barcelona bike-share data with PySpark + Delta Lake

Batch data pipeline over Barcelona's **Bicing** open data (Open Data BCN), built with a **medallion architecture** (bronze → silver → gold) on **PySpark 3.5** and **Delta Lake**, with data-quality flags and unit tests.

**Question it answers:** *which stations run out of bikes or docks, when, and why?*

---

## Key findings (October 2026)

| | |
|---|---|
| Records processed | **3.98 M** station snapshots (545 stations, ~every 5 min) |
| Records used for analysis | **3.93 M** (98.7 %), the rest excluded by explicit quality rules |
| Correlation altitude ↔ % time empty | **+0.72** |
| Correlation altitude ↔ % time full | **−0.37** |

**1. Bikes flow downhill.** The higher the station, the more often it is empty:

| Altitude | Stations | % time empty | % time full |
|---|---|---|---|
| 0–20 m | 216 | 3.8 % | 4.5 % |
| 20–50 m | 177 | 15.0 % | 1.8 % |
| 50–100 m | 107 | 24.7 % | 0.9 % |
| 100 m + | 42 | **30.9 %** | 0.6 % |

Uphill districts (Sarrià-Sant Gervasi, avg. 90 m, empty **33 %** of the time) are drained, while seafront districts (Sant Martí, Ciutat Vella) fill up. The worst station (Av. Diagonal 652, Les Corts) is empty **almost half of the month**.

**2. Commuting peaks.** On weekdays the share of empty stations peaks at **09:00 (19.5 %)** and **18:00–19:00 (19 %)**, and is lowest at 06:00 (8.4 %).

> Correlation is not causation: altitude is mixed with other factors (residential vs. work areas, distance to the sea). It is, however, consistent with the well-known downhill-flow problem of bike-share systems in hilly cities.

---

## Architecture

```mermaid
flowchart LR
    A[Open Data BCN API<br/>monthly .7z files] -->|ingest.py| B[raw<br/>CSV]
    B -->|bronze.py / stations.py| C[(bronze<br/>Delta, all strings)]
    C -->|silver.py / stations.py| D[(silver<br/>typed, clean, flagged)]
    D -->|gold.py| E[(gold<br/>station_hourly<br/>station_summary)]
```

| Layer | Tables | What happens |
|---|---|---|
| **raw** | `data/raw/{status,info}/<month>/` | Downloaded via the CKAN API and unzipped, untouched |
| **bronze** | `station_status`, `station_info` | Loaded as-is (all strings) + lineage columns (`_source_file`, `_ingested_at`, `_month`) |
| **silver** | `station_status`, `stations` | Types, cleaning, deduplication and **quality flags**. Nothing useful is deleted, only flagged |
| **gold** | `station_hourly`, `station_summary` | Business rules: only reliable rows, metrics per station / hour, joined with location and altitude |

All writes are **idempotent** (`replaceWhere` on the `_month` partition): re-running a month replaces it without duplicating.

---

## Data quality decisions

Rules were defined **after profiling** bronze (`src/profile_bronze.py`), not by guesswork:

| Finding | Decision |
|---|---|
| `traffic` always `NA`, `ttl` always 0, `is_charging_station` always TRUE | Dropped (no information) |
| Booleans as `1/0` and `TRUE` | Normalised to boolean |
| Epoch timestamps | Converted to timestamps (Europe/Madrid) |
| Stations not reporting for over 1 h (38 k rows, ~1 %) | Flagged `is_stale`, excluded in gold |
| Mechanical + e-bikes ≠ total (15.5 k rows, 0.4 %) | Flagged `bikes_mismatch`, excluded in gold |
| Same station + same `last_reported` (7 k) | **Not** duplicates: same reading seen in several snapshots. Real duplicate key = station + snapshot time |
| `PLANNED` stations (`is_installed = 0`) | Kept in silver, excluded in gold |
| Station info: one snapshot every few minutes, 89 stations change attributes during the month | Latest snapshot per station (window function) |
| Postcodes without leading zero (`8013`) | Padded (`08013`) |
| Source data for October starts on **Oct 6** | Source limitation, documented here |

---

## How to run

**Requirements:** Python **3.11** (PySpark 3.5 does not support 3.13), Java 17+ and, on Windows, [`winutils.exe`](https://github.com/cdarlint/winutils) in `C:\hadoop\bin`.

```bash
python -m venv .venv
.venv\Scripts\activate          # Linux/Mac: source .venv/bin/activate
pip install -r requirements.txt

python src/ingest.py 2026_10          # station status
python src/ingest.py 2026_10 info     # station information
python src/bronze.py 2026_10
python src/silver.py 2026_10
python src/stations.py 2026_10
python src/gold.py 2026_10
```

## Tests

```bash
pytest -v
```

8 unit tests cover the silver rules (types, booleans, occupancy, stale and mismatch flags, invalid rows, deduplication) using small hand-made DataFrames.

---

## Project structure

```
bicing-pipeline/
├── src/
│   ├── spark_session.py    # Spark + Delta session
│   ├── ingest.py           # Open Data BCN API -> raw
│   ├── bronze.py           # raw -> bronze (status)
│   ├── profile_bronze.py   # profiling used to define silver rules
│   ├── silver.py           # bronze -> silver (status)
│   ├── stations.py         # raw -> bronze -> silver (station info)
│   └── gold.py             # silver -> gold + analysis
├── tests/                  # pytest
└── data/                   # not versioned
```

## Next steps

- Process several months and compare seasons.
- Orchestrate monthly runs (Airflow / Databricks Jobs).
- Dashboard (Power BI) on top of the gold tables.

---

**Data:** [Open Data BCN](https://opendata-ajuntament.barcelona.cat/) — Ajuntament de Barcelona, CC BY 4.0.
**Author:** Alejandro Estevez Ruiz · [GitHub](https://github.com/AlejandroEstevez-Pro) · [LinkedIn](https://www.linkedin.com/in/alejandro-estevez-ruiz-18675aaa/)
