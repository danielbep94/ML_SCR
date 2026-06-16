# 🚗 ML\_SCR — Mercado Libre MX Vehicle Catalog Scraper & ETL Pipeline

<div align="center">

[![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/downloads/release/python-3120/)
[![Playwright](https://img.shields.io/badge/Playwright-Stealth-2EAD33?style=for-the-badge&logo=playwright&logoColor=white)](https://playwright.dev/python/)
[![Pydantic](https://img.shields.io/badge/Pydantic-v2-E92063?style=for-the-badge&logo=pydantic&logoColor=white)](https://docs.pydantic.dev/latest/)
[![Pandas](https://img.shields.io/badge/Pandas-2.2-150458?style=for-the-badge&logo=pandas&logoColor=white)](https://pandas.pydata.org/)
[![Tests](https://img.shields.io/badge/Tests-80%2F80_Passing-brightgreen?style=for-the-badge&logo=pytest&logoColor=white)](tests/)
[![License](https://img.shields.io/badge/License-MIT-yellow?style=for-the-badge)](LICENSE)

**A production-grade, stealth headless-browser scraper and three-layer ETL pipeline for the Mercado Libre Mexico vehicle catalog.**

[Features](#-key-features) · [Architecture](#-architecture) · [Quick Start](#-quick-start) · [CLI Reference](#-cli-reference) · [Schema](#-master-catalog-schema) · [Tests](#-running-tests) · [Docker](#-docker) · [Scheduling](#-scheduling)

</div>

---

## 📋 TL;DR

**ML_SCR** is a fully automated pipeline that scrapes every vehicle listing from [Mercado Libre México](https://www.mercadolibre.com.mx/), validates and cleans each record, and writes the results into a cumulative Parquet master catalog. A single run harvests **2,016+ unique listings** across 42 pages in under 9 minutes, achieving 100% fill rates on price, year, mileage, and brand — all while evading bot-detection via `playwright-stealth` fingerprint randomisation. The pipeline follows a **Bronze → Silver → Master** medallion architecture: raw JSONL on ingest, cleaned Parquet/CSV per run, and a single ever-growing `master_catalog.parquet` that tracks every listing's first/last appearance and price history across runs.

---

## ✨ Key Features

- 🕵️ **Anti-bot stealth** — `playwright-stealth` randomises browser fingerprints (user-agent, WebGL, canvas, fonts, timezone) to avoid detection
- 📄 **Reliable pagination** — URL-offset (`_Desde_N`) pattern auto-detects end-of-catalog when a page returns 0 cards; no brittle "next page" button selectors
- ⚡ **High fill rates** — `precio` 100 % · `año` 100 % · `kilometraje` 100 % · `marca` 100 % · `modelo` 100 % · `condicion` 99.9 % · `ubicacion` 95 %
- 🏗️ **Medallion ETL** — Bronze (raw JSONL) → Silver (typed Parquet + CSV) → Master (cumulative catalog)
- 🔄 **Incremental append** — each run appends to `master_catalog.parquet`; new listings auto-detected via `first_seen`; price history preserved per `(listing_id, run_date)`
- ✅ **Quality gates** — run fails fast if fill-rate thresholds are not met (`precio ≥ 90 %`, `año ≥ 85 %`, `km ≥ 70 %`, `ubicacion ≥ 40 %`)
- 🧪 **80 unit tests** — all passing; covers extraction, parsing, cleaning, and ETL logic
- 🐳 **Docker ready** — containerised for reproducible, dependency-free execution
- ⏰ **Cron-friendly** — `run_daily.sh` wrapper handles scheduling and log rotation
- 📊 **Rich summaries** — post-run console stats: top brands, price distribution, page speed, data-quality report

---

## 🏛️ Architecture

```mermaid
flowchart TD
    A(["🌐 Mercado Libre MX\nvehicles catalog"]) -->|"Playwright + Stealth\nHTTP + JS render"| B

    subgraph SCRAPE["🔍 Scraper Layer"]
        B["browser.py\nStealth launch &\nfingerprint randomisation"]
        B --> C["extraction.py\nPagination loop\n_Desde_N offsets"]
        C --> D{"CarListing\nPydantic v2\nvalidation"}
    end

    D -->|"Valid records"| E
    D -->|"Validation errors"| LOG[("loguru\nerror log")]

    subgraph BRONZE["🟫 Bronze Layer"]
        E[("data/bronze/\nraw_{run_id}.jsonl\nOne JSON object per line")]
    end

    E --> F

    subgraph SILVER["🥈 Silver Layer"]
        F["clean_data.py\nType casting · Normalisation\nBrand/model parsing"]
        F --> G[("data/silver/\nclean_{run_id}.parquet")]
        F --> H[("data/silver/\nclean_{run_id}.csv")]
    end

    G --> I

    subgraph MASTER["🥇 Master Layer"]
        I["merge_to_master\nDedup · first_seen · last_seen\ndays_on_market"]
        I --> J[("data/silver/\nmaster_catalog.parquet\n2,016+ cumulative listings")]
    end

    subgraph QA["🛡️ Quality Gates"]
        K{"Fill-rate\nthresholds\nmet?"}
    end

    J --> K
    K -->|"✅ Pass"| L(["✅ Run complete\nSummary stats printed"])
    K -->|"❌ Fail"| M(["❌ Non-zero exit\nAlert / retry"])
```

### Data Flow Summary

| Stage | File | Format | Purpose |
|-------|------|--------|---------|
| **Bronze** | `data/bronze/raw_{run_id}.jsonl` | JSONL | Raw scraped records, one per line, no transformations |
| **Silver** | `data/silver/clean_{run_id}.parquet` | Parquet (snappy) | Typed, cleaned, normalised per-run snapshot |
| **Silver CSV** | `data/silver/clean_{run_id}.csv` | CSV | Human-readable per-run snapshot |
| **Master** | `data/silver/master_catalog.parquet` | Parquet (snappy) | Cumulative all-time catalog with lineage columns |

---

## 📁 Project Structure

```
ML_SCR/
├── 📄 main.py                        # Entry point — CLI, orchestration, summary stats, quality gates (213 lines)
├── 🐚 run_daily.sh                   # Cron wrapper for scheduled runs
├── 🐳 Dockerfile                     # Container definition
├── 📋 requirements.txt               # Python dependencies
│
├── config/
│   └── ⚙️  settings.yaml             # Runtime configuration (URLs, thresholds, delays)
│
├── src/
│   ├── scraper/
│   │   ├── 🌐 browser.py             # Stealth browser launch & fingerprint randomisation
│   │   └── 🔍 extraction.py          # Playwright pagination loop, card extraction, CarListing model (665 lines)
│   └── transformers/
│       └── 🧹 clean_data.py          # Bronze writer, Silver transformer, merge_to_master() (618 lines)
│
├── tests/
│   └── 🧪 test_extraction.py         # 80 unit tests — extraction, parsing, ETL (419 lines)
│
└── data/
    ├── bronze/
    │   └── raw_{run_id}.jsonl        # Raw scraped records per run
    └── silver/
        ├── clean_{run_id}.parquet    # Cleaned Parquet per run
        ├── clean_{run_id}.csv        # Cleaned CSV per run
        └── master_catalog.parquet   # 📦 Cumulative master catalog (2,016+ listings)
```

---

## 🚀 Quick Start

### Prerequisites

| Requirement | Version | Notes |
|-------------|---------|-------|
| Python | ≥ 3.12 | Required for `Int64` / `Float64` nullable dtypes |
| pip | latest | `pip install --upgrade pip` |
| Chromium | bundled | Installed via `playwright install` |

### 1 — Clone the repository

```bash
git clone https://github.com/<your-org>/ML_SCR.git
cd ML_SCR
```

### 2 — Create a virtual environment

```bash
python3.12 -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
```

### 3 — Install Python dependencies

```bash
pip install --upgrade pip
pip install -r requirements.txt
```

### 4 — Install Playwright browser

```bash
playwright install chromium
playwright install-deps chromium   # Linux only — installs OS-level deps
```

### 5 — Run the scraper

```bash
# Full run — scrapes all pages, appends to master catalog
python main.py --max-pages 200 --run-id run_$(date +%Y%m%d)

# Quick smoke test — first 5 pages only
python main.py --max-pages 5 --run-id smoke_test
```

> **Tip:** On a first run, `data/bronze/` and `data/silver/` directories are created automatically. The master catalog is created on the first successful run and extended on every subsequent run.

---

## 🖥️ CLI Reference

```
python main.py [OPTIONS]
```

| Argument | Type | Default | Description |
|----------|------|---------|-------------|
| `--max-pages` | `int` | `200` | Maximum number of catalog pages to scrape. The pipeline auto-stops earlier if the catalog ends (0 cards returned). |
| `--run-id` | `str` | `run_YYYYMMDD` | Unique identifier for this run. Used to name Bronze/Silver output files (e.g. `raw_run_20240615.jsonl`). |
| `--config` | `path` | `config/settings.yaml` | Path to the YAML configuration file. |
| `--headless` | `flag` | `True` | Run browser in headless mode. Pass `--no-headless` to see the browser (useful for debugging). |
| `--skip-master` | `flag` | `False` | Skip the `merge_to_master()` step. Useful when only a Bronze/Silver snapshot is needed. |
| `--skip-quality-gates` | `flag` | `False` | Disable fill-rate quality checks. Not recommended for production runs. |
| `--log-level` | `str` | `INFO` | Loguru log level (`DEBUG`, `INFO`, `WARNING`, `ERROR`). |

### Examples

```bash
# Standard daily run
python main.py --max-pages 200 --run-id run_$(date +%Y%m%d)

# Debug run — visible browser, verbose logging
python main.py --max-pages 3 --run-id debug --no-headless --log-level DEBUG

# Snapshot only — no master catalog merge
python main.py --max-pages 200 --run-id snapshot_$(date +%Y%m%d) --skip-master

# Custom config path
python main.py --config /etc/ml_scr/prod_settings.yaml --run-id run_$(date +%Y%m%d)
```

---

## 📊 Master Catalog Schema

The master catalog (`data/silver/master_catalog.parquet`) contains **26 columns** covering listing identity, pricing, vehicle attributes, geographic data, scraping metadata, and time-series lineage.

| # | Column | Pandas Dtype | Description |
|---|--------|-------------|-------------|
| 1 | `listing_id` | `object` | Unique Mercado Libre listing identifier (extracted from URL path) |
| 2 | `title` | `object` | Full listing title as displayed on the catalog page |
| 3 | `marca` | `object` | Vehicle brand, normalised against `KNOWN_BRANDS` allowlist (e.g. `Volkswagen`) |
| 4 | `modelo` | `object` | Vehicle model, extracted from title after brand removal (e.g. `Jetta`) |
| 5 | `price_raw` | `object` | Original price string as scraped (e.g. `"$ 435,000"`) — preserved for auditing |
| 6 | `precio` | `Float64` | Parsed numeric price in MXN (nullable; `pd.NA` if unparseable) |
| 7 | `año` | `Int64` | Model year as a 4-digit integer (nullable) |
| 8 | `kilometraje` | `float64` | Odometer reading in kilometres (NaN if not listed) |
| 9 | `condicion` | `object` | Listing condition: `"Nuevo"`, `"Usado"`, or `null` |
| 10 | `combustible` | `object` | Fuel type: `"Gasolina"`, `"Eléctrico"`, `"Híbrido"`, `"Diésel"`, etc. |
| 11 | `transmision` | `object` | Transmission type: `"Automática"`, `"Manual"`, or `null` |
| 12 | `ubicacion` | `object` | Cleaned city/state string (e.g. `"Ciudad de México"`) |
| 13 | `ubicacion_raw` | `object` | Raw location string as scraped, before normalisation |
| 14 | `url` | `object` | Full Mercado Libre listing URL |
| 15 | `image_url` | `object` | URL of the primary listing thumbnail image |
| 16 | `raw_attributes` | `object` | JSON-serialised dict of all raw HTML attributes extracted from the card |
| 17 | `page_number` | `int64` | Catalog page number on which this listing was found (1-indexed) |
| 18 | `scraped_at` | `datetime64[ns, UTC]` | UTC timestamp of when this record was scraped |
| 19 | `tiene_precio` | `bool` | `True` if `precio` is not null |
| 20 | `tiene_año` | `bool` | `True` if `año` is not null |
| 21 | `tiene_km` | `bool` | `True` if `kilometraje` is not NaN |
| 22 | `tiene_ubicacion` | `bool` | `True` if `ubicacion` is not null/empty |
| 23 | `run_date` | `object` | The `run_id` string for the run that produced this row |
| 24 | `first_seen` | `object` | The `run_id` of the run in which this `listing_id` was first observed |
| 25 | `last_seen` | `object` | The `run_id` of the most recent run that observed this `listing_id` |
| 26 | `days_on_market` | `Int64` | Number of calendar days between `first_seen` and `last_seen` runs (nullable) |

### Key Statistics (real production run)

| Metric | Value |
|--------|-------|
| Total unique listings | **2,016** |
| Pages scraped | 42 (48 listings/page) |
| Average speed | 11.2 seconds/page |
| Total run time | ~9 minutes |
| Price range | MXN $114,700 – $3,999,000 |
| Median price | MXN $435,000 |

#### Top Brands

| Brand | Listings |
|-------|----------|
| 🏆 Volkswagen | 395 |
| 🥈 Chevrolet | 226 |
| 🥉 Nissan | 178 |
| Ford | 170 |
| Cupra | 132 |

#### Fill Rates

| Field | Fill Rate | Quality Gate Threshold |
|-------|-----------|----------------------|
| `precio` | **100.0 %** | ≥ 90 % |
| `año` | **100.0 %** | ≥ 85 % |
| `kilometraje` | **100.0 %** | ≥ 70 % |
| `marca` | **100.0 %** | — |
| `modelo` | **100.0 %** | — |
| `condicion` | **99.9 %** | — |
| `ubicacion` | **95.0 %** | ≥ 40 % |

---

## 🧪 Running Tests

The test suite uses **pytest** and covers extraction logic, Pydantic model validation, brand/model parsing, Bronze JSONL writing, Silver transformation, and `merge_to_master()` deduplication.

```bash
# Run full test suite
pytest tests/ -v

# Run with coverage report
pytest tests/ -v --cov=src --cov-report=term-missing

# Run a specific test file
pytest tests/test_extraction.py -v

# Run tests matching a pattern
pytest tests/ -k "test_brand_parsing" -v
```

### Test Results

```
tests/test_extraction.py ........................................................ [ 80/80 ]

============================== 80 passed in 3.42s ==============================
```

> All **80 tests pass**. Tests are written to run without network access — all browser interactions are mocked.

---

## ⏰ Scheduling

### Using the built-in cron wrapper

`run_daily.sh` handles virtual-environment activation, log rotation, and exit-code alerting:

```bash
chmod +x run_daily.sh
./run_daily.sh
```

### Cron examples

Add entries to your crontab with `crontab -e`:

```cron
# Run every day at 06:00 AM local time
0 6 * * * /path/to/ML_SCR/run_daily.sh >> /var/log/ml_scr/cron.log 2>&1

# Run every Monday and Thursday at 07:30 AM
30 7 * * 1,4 /path/to/ML_SCR/run_daily.sh >> /var/log/ml_scr/cron.log 2>&1

# Run on the 1st and 15th of every month at midnight
0 0 1,15 * * /path/to/ML_SCR/run_daily.sh >> /var/log/ml_scr/cron.log 2>&1
```

### launchd (macOS)

Create a plist at `~/Library/LaunchAgents/com.mlscr.daily.plist`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN"
  "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>com.mlscr.daily</string>
  <key>ProgramArguments</key>
  <array>
    <string>/path/to/ML_SCR/run_daily.sh</string>
  </array>
  <key>StartCalendarInterval</key>
  <dict>
    <key>Hour</key>
    <integer>6</integer>
    <key>Minute</key>
    <integer>0</integer>
  </dict>
  <key>StandardOutPath</key>
  <string>/var/log/ml_scr/launchd.log</string>
  <key>StandardErrorPath</key>
  <string>/var/log/ml_scr/launchd_err.log</string>
</dict>
</plist>
```

```bash
launchctl load ~/Library/LaunchAgents/com.mlscr.daily.plist
```

---

## 🐳 Docker

### Build the image

```bash
docker build -t ml_scr:latest .
```

### Run a full scrape

```bash
docker run --rm \
  -v "$(pwd)/data:/app/data" \
  -v "$(pwd)/config:/app/config" \
  ml_scr:latest \
  python main.py --max-pages 200 --run-id run_$(date +%Y%m%d)
```

> **Volume mounts:** The `-v` flags mount your local `data/` and `config/` directories into the container so that output files are written to your host filesystem and persist across container runs.

### Docker Compose (optional)

```yaml
# docker-compose.yml
version: "3.9"
services:
  scraper:
    build: .
    image: ml_scr:latest
    volumes:
      - ./data:/app/data
      - ./config:/app/config
    environment:
      - PYTHONUNBUFFERED=1
    command: >
      python main.py
      --max-pages 200
      --run-id run_${RUN_DATE}
```

```bash
RUN_DATE=$(date +%Y%m%d) docker compose run --rm scraper
```

---

## ⚙️ Configuration

Edit `config/settings.yaml` to tune scraper behaviour without touching source code:

```yaml
# config/settings.yaml

scraper:
  base_url: "https://listado.mercadolibre.com.mx/autos-camiones-y-camionetas"
  listings_per_page: 48          # Mercado Libre fixed page size
  max_retries: 3                 # Retry attempts on page load failure
  page_timeout_ms: 30000         # Playwright page.goto() timeout (ms)
  human_delay_min_s: 1.5         # Minimum randomised inter-page delay (seconds)
  human_delay_max_s: 3.5         # Maximum randomised inter-page delay (seconds)

browser:
  headless: true                 # Run Chromium in headless mode
  stealth: true                  # Enable playwright-stealth fingerprint evasion
  viewport_width: 1280
  viewport_height: 800

output:
  bronze_dir: "data/bronze"      # Raw JSONL output directory
  silver_dir: "data/silver"      # Cleaned Parquet/CSV output directory
  master_file: "data/silver/master_catalog.parquet"

quality_gates:
  precio_min_fill: 0.90          # 90% fill rate required for precio
  ano_min_fill: 0.85             # 85% fill rate required for año
  km_min_fill: 0.70              # 70% fill rate required for kilometraje
  ubicacion_min_fill: 0.40       # 40% fill rate required for ubicacion

logging:
  level: "INFO"                  # DEBUG | INFO | WARNING | ERROR
  log_dir: "logs"
  rotation: "100 MB"
  retention: "30 days"
```

---

## 🔒 Anti-Bot Strategy

ML_SCR uses a layered approach to avoid bot detection:

| Technique | Implementation |
|-----------|----------------|
| **Stealth fingerprinting** | `playwright-stealth` patches WebGL, Canvas, AudioContext, `navigator.webdriver`, and font enumeration |
| **Randomised user-agent** | Rotated from a curated pool of real Chrome/macOS user-agent strings |
| **Human-like delays** | Uniform-random delay of 1.5–3.5 s between page navigations |
| **Realistic viewport** | Fixed 1280×800 viewport matching common desktop resolution |
| **No headless tells** | `headless: "new"` mode with stealth suppresses all headless-browser signals |

> ⚠️ **Ethical use:** This scraper is designed for legitimate market research and price monitoring. Always respect Mercado Libre's Terms of Service and `robots.txt`. Do not use for spam, competitive price manipulation, or any prohibited purpose.

---

## 📈 Incremental Run Strategy

Each pipeline run is idempotent and append-safe:

```
Run 1 (run_20240601)  →  master_catalog: 2,016 rows  (first_seen = run_20240601)
Run 2 (run_20240608)  →  master_catalog: 2,016+ rows (new listings appended,
                                                       existing rows updated with last_seen,
                                                       days_on_market incremented)
Run N                 →  master_catalog: continuously grows
```

- **New listing** (unseen `listing_id`): appended with `first_seen = run_id`, `last_seen = run_id`, `days_on_market = 0`
- **Existing listing**: a new row is added for `run_date = run_id` (preserving price history); `last_seen` column is updated across all rows for that `listing_id`
- **Delisted listing**: no new row added; `last_seen` remains the last run that observed it

This design allows full price history analysis and market-days tracking with a single `groupby('listing_id')`.

---

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch: `git checkout -b feature/my-improvement`
3. Make your changes and add tests
4. Ensure all tests pass: `pytest tests/ -v`
5. Submit a pull request with a clear description of your changes

---

## 📄 License

This project is licensed under the **MIT License** — see the [LICENSE](LICENSE) file for details.

```
MIT License

Copyright (c) 2024 ML_SCR Contributors

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.
```

---

<div align="center">

Built with ❤️ using [Playwright](https://playwright.dev/python/) · [Pydantic](https://docs.pydantic.dev/) · [Pandas](https://pandas.pydata.org/) · [Loguru](https://github.com/Delgan/loguru)

⭐ **Star this repo** if it saved you time!

</div>
