# Software Design Document (SDD)
## ML_SCR — Mercado Libre MX Vehicle Catalog Scraper & ETL Pipeline

---

| Field | Value |
|---|---|
| **Document Version** | 1.0.0 |
| **Date** | 2026-06-15 |
| **Authors** | Victor Daniel |
| **Status** | Active — Production |
| **Language** | Python 3.12 |
| **Repository** | `/Users/victordaniel/ML_SCR` |

---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [Scope and Objectives](#2-scope-and-objectives)
3. [System Architecture Overview](#3-system-architecture-overview)
4. [Component Design](#4-component-design)
5. [Data Model](#5-data-model)
6. [ETL Pipeline Walkthrough](#6-etl-pipeline-walkthrough)
7. [Pagination Design Decision](#7-pagination-design-decision)
8. [Anti-Bot Strategy](#8-anti-bot-strategy)
9. [Quality Gates and Monitoring](#9-quality-gates-and-monitoring)
10. [Master Catalog Design](#10-master-catalog-design)
11. [Known Issues and Limitations](#11-known-issues-and-limitations)
12. [Future Improvements](#12-future-improvements)
13. [Testing Strategy](#13-testing-strategy)

---

## 1. Executive Summary

ML_SCR is a production-grade asynchronous web scraper and ETL pipeline that extracts, validates, normalises, and persists vehicle listings from the Mercado Libre México automotive catalog (`autos.mercadolibre.com.mx/autos`).

The system is designed around three core engineering priorities:

1. **Robustness** — The scraper must tolerate Mercado Libre's frequent CSS class renames, mixed card DOM schemas (VPP vs. regular), and anti-bot measures without requiring constant manual maintenance.
2. **Data Quality** — Every record passes through a typed Pydantic schema at extraction time and a full normalisation pipeline before reaching the Silver layer. Boolean QA flags are attached to every row.
3. **Longitudinal tracking** — The Master Catalog accumulates all runs into a single Parquet file keyed on `(listing_id, run_date)`, enabling price-trend analysis, days-on-market calculation, and listing churn detection over time.

The pipeline processes ~2,016 listings across ~42 pages in a single run, taking approximately 3–5 minutes at the default jitter delay (1.5–3.5 seconds per page).

---

## 2. Scope and Objectives

### 2.1 In Scope

| Capability | Description |
|---|---|
| Catalog scraping | Full pagination of `autos.mercadolibre.com.mx/autos` using URL-offset strategy |
| Card extraction | 15 raw fields per listing (see §5) |
| Bronze persistence | Per-run idempotent JSONL append |
| Silver transformation | Typed, normalised Parquet + CSV with QA flags |
| Master catalog | Cumulative multi-run Parquet with `first_seen` / `last_seen` / `days_on_market` |
| Anti-bot stealth | `playwright-stealth` + UA rotation + viewport randomisation + resource blocking |
| CLI interface | `argparse`-based with `--max-pages`, `--run-id`, `--delay-min`, `--delay-max`, `--headless` |
| Unit testing | 80 unit tests covering all parsing functions and the ETL pipeline |

### 2.2 Out of Scope

| Capability | Reason |
|---|---|
| Listing detail-page scraping | Would require one request per listing; adds complexity and latency |
| `combustible` / `transmision` extraction | Only available on detail pages, not card-level DOM |
| Proxy rotation | Single-IP stealth is sufficient for catalog-level scraping |
| Real-time streaming | Batch-run model; not event-driven |
| Authentication / user accounts | Public catalog requires no login |

### 2.3 Objectives

- Extract **all** available vehicle listings from the ML MX catalog in one run
- Achieve **>=90% fill rate** on `precio`, **>=85%** on `ano`, **>=70%** on `kilometraje`
- Persist data in formats suitable for both ad-hoc analysis (CSV) and high-performance ML pipelines (Parquet via PyArrow)
- Enable longitudinal tracking across runs without manual reconciliation

---

## 3. System Architecture Overview

### 3.1 High-Level Component Diagram

```mermaid
graph TD
    CLI["main.py\nCLI / Orchestrator"]

    subgraph Scraper["src/scraper/"]
        BM["browser.py\nBrowserManager"]
        EX["extraction.py\nExtraction Engine"]
    end

    subgraph Transformer["src/transformers/"]
        CD["clean_data.py\nETL Pipeline"]
    end

    subgraph DataLake["data/"]
        BR["bronze/\nraw_{run_id}.jsonl"]
        SV["silver/\nclean_{run_id}.parquet\nclean_{run_id}.csv"]
        MA["silver/\nmaster_catalog.parquet"]
    end

    subgraph External["External"]
        ML["autos.mercadolibre.com.mx/autos\n_Desde_1, _Desde_49 ..."]
    end

    CLI -->|"BrowserConfig + run_id"| BM
    BM -->|"Stealthed Page"| EX
    EX -->|"HTTP GET _Desde_N"| ML
    ML -->|"HTML DOM"| EX
    EX -->|"list[CarListing]"| CLI
    CLI -->|"listings + run_id"| CD
    CD -->|"JSONL append"| BR
    CD -->|"Parquet + CSV"| SV
    CD -->|"Append + dedup"| MA
```

### 3.2 Data Flow Diagram

```mermaid
sequenceDiagram
    participant main as main.py
    participant bm as BrowserManager
    participant ex as extraction.py
    participant ML as mercadolibre.com.mx
    participant etl as clean_data.py
    participant fs as Filesystem

    main->>bm: BrowserManager(BrowserConfig).__aenter__()
    bm->>bm: launch Chromium (stealth, UA, viewport)
    bm-->>main: BrowserManager instance
    main->>bm: new_page()
    bm->>bm: stealth_async(page) + init_script
    bm-->>main: Page

    main->>ex: run_pagination_loop(page, base_url, max_pages)

    loop for page 1..N (offset = (page-1)*48 + 1)
        ex->>ML: page.goto(base_url/_Desde_{offset})
        ML-->>ex: HTML
        ex->>ex: extract_page_listings() - [CarListing, ...]
        ex->>ex: human_delay(1.5-3.5s)
    end

    ex-->>main: list[CarListing] (all pages)

    main->>etl: run_etl(listings, run_id)
    etl->>fs: save_bronze() - data/bronze/raw_{run_id}.jsonl
    etl->>etl: transform_bronze_to_silver()
    etl->>fs: write data/silver/clean_{run_id}.parquet + .csv
    etl->>fs: merge_to_master() - data/silver/master_catalog.parquet
    etl-->>main: (silver_df, master_df)

    main->>main: log per-run summary + quality gates
```

### 3.3 Directory Layout

```
ML_SCR/
├── main.py                          # Async orchestrator + CLI
├── requirements.txt
├── pytest.ini
├── Dockerfile
├── run_daily.sh                     # Cron wrapper
├── .env.example
│
├── src/
│   ├── scraper/
│   │   ├── browser.py               # BrowserManager factory
│   │   └── extraction.py            # CarListing schema + extraction engine
│   └── transformers/
│       └── clean_data.py            # Bronze->Silver->Master ETL
│
├── tests/
│   └── test_extraction.py           # 80 unit tests
│
├── data/
│   ├── bronze/
│   │   └── raw_{run_id}.jsonl       # Raw records (append-only)
│   └── silver/
│       ├── clean_{run_id}.parquet   # Per-run cleaned data
│       ├── clean_{run_id}.csv       # Per-run CSV (Excel-compatible)
│       └── master_catalog.parquet   # Cumulative all-runs dataset
│
├── logs/
│   └── scrape_{run_id}.log
│
└── docs/
    └── SDD.md                       # <- this document
```

---

## 4. Component Design

### 4.1 `src/scraper/browser.py` — BrowserManager

**Responsibility:** Factory that provides fully stealthed, fingerprint-randomised Playwright `Page` objects to the extraction engine.

#### 4.1.1 Key Data Structures

```python
@dataclass
class ProxyConfig:
    server: str          # e.g. "http://proxy.example.com:8080"
    username: Optional[str] = None
    password: Optional[str] = None

@dataclass
class BrowserConfig:
    headless: bool = True
    proxy: Optional[ProxyConfig] = None
    locale: str = "es-MX"
    timezone: str = "America/Mexico_City"
    slow_mo: int = 0
    extra_args: list[str] = field(default_factory=list)
```

#### 4.1.2 `BrowserManager` Lifecycle

`BrowserManager` is an async context manager:

```python
async with BrowserManager(config) as manager:
    page = await manager.new_page()
    # ... scrape ...
# browser and playwright handle are closed automatically
```

**`start()`** launches Chromium with the following hardened flags:
- `--disable-blink-features=AutomationControlled` — hides WebDriver automation signal
- `--disable-dev-shm-usage` — required for Docker/container stability
- `--no-sandbox` / `--disable-setuid-sandbox` — required for non-root Docker execution
- `--lang=es-MX` — sets browser locale to Mexico Spanish

#### 4.1.3 `new_context()` — Fingerprint Randomisation

Each new context is created with a **randomly selected** User-Agent from a pool of 8 (Chrome macOS, Chrome Windows, Firefox macOS, Edge Windows) and one of 5 viewport sizes (1280x800 through 1920x1080).

Extra HTTP headers mimic a real MX browser session:
```
Accept-Language: es-MX,es;q=0.9,en-US;q=0.8,en;q=0.7
Sec-Fetch-Site: none
Sec-Fetch-Mode: navigate
Sec-Fetch-Dest: document
```

**Resource blocking** is configured at the context level via `context.route()`:
- Images, fonts, media -> aborted (dramatic speed improvement)
- Analytics/ad scripts (Google Analytics, Doubleclick, Facebook, Amplitude, Sentry) -> aborted

#### 4.1.4 `new_page()` — Stealth Application

After creating a context, `new_page()`:
1. Calls `stealth_async(page)` from `playwright-stealth` — patches ~30 navigator properties
2. Injects an `addInitScript` that overrides:
   - `navigator.webdriver` -> `undefined`
   - `navigator.plugins` -> `[1,2,3,4,5]`
   - `navigator.languages` -> `['es-MX','es','en']`
   - `window.chrome` -> `{ runtime: {} }`

---

### 4.2 `src/scraper/extraction.py` — Extraction Engine

**Responsibility:** Defines the bronze-layer Pydantic schema (`CarListing`), implements all DOM extraction logic, and drives the paginated scraping loop.

#### 4.2.1 `CarListing` Pydantic Model

The schema has 15 fields across four logical groups:

| Group | Fields |
|---|---|
| **Identity** | `listing_id`, `url` |
| **Descriptive** | `title`, `price_raw`, `precio_numerico`, `image_url` |
| **Vehicle-specific** | `marca`, `modelo`, `ano_raw`, `condicion`, `ubicacion` |
| **Metadata** | `raw_attributes`, `page_number`, `scraped_at` |

**Key validators:**

- `strip_tracking_params` — removes `#fragment` and `?query` from all URLs before storage. ML uses both delimiters as tracking vectors (e.g. `MLM-123_JM#polycard_client=search-desktop&tracking_id=abc`).
- `derive_listing_id_from_url` — auto-populates `listing_id` from URL regex `MLM-?(\d+)` if not already set. This handles cards where the ID is embedded in the anchor href but not a separate attribute.

#### 4.2.2 `SELECTORS` Dictionary

Because Mercado Libre periodically renames CSS classes, every DOM target has **multiple fallback selectors tried in priority order**. This is the core resilience mechanism.

```python
SELECTORS = {
    "card":        [".ui-search-layout__item", ".poly-card", "[data-testid='polycards-grid-item']"],
    "title":       ["h2.ui-search-item__title", ".poly-component__title", ...],
    "price":       [".andes-money-amount__fraction", ".poly-price__current ...", ...],
    "attrs":       [".poly-attributes_list__item",        # underscore (current, June 2026)
                    ".poly-attributes-list__item", ...],  # hyphen (legacy fallback)
    "location":    [".poly-component__location", ".ui-search-item__location", ...],
    "seller":      [".poly-component__seller", ".ui-search-official-store-label"],
    "highlight":   [".poly-component__highlight", ...],
    "price_aria":  [".andes-money-amount[aria-label]", ...],
    "image":       ["img.poly-component__picture", ...],
    "next_btn":    [".andes-pagination__button--next a", "a[title='Siguiente']", ...],
    "next_disabled": [".andes-pagination__button--next.andes-pagination__button--disabled", ...],
}
```

> **Note on `attrs`:** ML uses **underscore** in `.poly-attributes_list__item` (current DOM, June 2026). The old hyphen variant `.poly-attributes-list__item` is kept as a fallback. This distinction caused a previous data-loss issue where 0% of attribute fields were being extracted.

#### 4.2.3 Delay Utilities

Two delay functions mimic human browsing behaviour:

**`human_delay(min_s, max_s)`** — Inter-page delay using a **Beta(2, 5) distribution**, which peaks around 28% of the range (biased toward the lower bound). This makes the scraper feel fast but unpredictable to timing-based bot detectors.

```python
beta_sample = random.betavariate(2, 5)
delay = min_s + beta_sample * (max_s - min_s)
await asyncio.sleep(delay)
```

**`micro_delay(min_ms, max_ms)`** — Sub-second delay between individual card DOM reads (200–800 ms), implemented as a uniform random integer.

#### 4.2.4 Condition Classification — `_classify_condicion()`

This function resolves a known ambiguity: the word `"NUEVO"` is a substring of `"SEMINUEVO"`, so a naive `if "NUEVO" in text` check would incorrectly classify used-car listings as new.

**Rule order (priority):**
1. Highlight contains `"USADO"` or `"SEMINUEVO"` -> `"Usado"` (**checked first**)
2. Highlight contains `"0 KM"`, `"0KM"`, or word-boundary `\bNUEVO\b` -> `"Nuevo"`
3. Any attribute is `"0 Km"` / `"0KM"` / `"0 KMS"` -> `"Nuevo"`
4. Any attribute matches `\d[\d,.]+\s*KM` -> `"Usado"`
5. Default -> `None`

```python
if "USADO" in upper or "SEMINUEVO" in upper:
    return "Usado"
if "0 KM" in upper or re.search(r"\bNUEVO\b", upper):
    return "Nuevo"
```

#### 4.2.5 Brand/Model Parsing — `_parse_marca_modelo()`

The central challenge: **the `.poly-component__seller` element contains different things on different card types.**

| Card Type | Seller Element Contains | Example |
|---|---|---|
| VPP / OEM | Brand name | `"Nissan Tienda oficial"` |
| Regular used-car | Dealer business name | `"Grupo Autouno"`, `"Seminuevos GDL"` |

**Strategy:**
1. Read seller text and clean it (strip `"tienda oficial"`, `"verificado"` suffixes via regex)
2. Check if the first word of the cleaned seller text is in `KNOWN_BRANDS` (a `frozenset` of 50 OEM marques)
3. If yes -> use it as `marca`
4. If no (dealer name) -> extract `marca` from `title.split()[0]`
5. `modelo` -> first token in `title` **after** the brand token (case-insensitive match)

```python
KNOWN_BRANDS: frozenset[str] = frozenset({
    "acura", "alfa", "audi", "bmw", "buick", "cadillac", "chevrolet",
    "chrysler", "dodge", "ford", "honda", "hyundai", "kia", "mazda",
    "mercedes", "nissan", "toyota", "volkswagen", "volvo", "byd", ...
})
```

#### 4.2.6 `extract_card()` — Per-Card Extraction

The central extraction function. Its flow:

1. `micro_delay(50, 150)` — avoid hammering the renderer
2. Extract `title` and `price_raw` using `_try_text()` with selector fallback chain
3. Extract `precio_numerico` from the `aria-label` attribute of the price element (e.g. `"625900 pesos mexicanos"` -> `625900`). This bypasses locale-specific number formatting issues entirely.
4. Extract `url` via `_try_attr()` on the anchor element
5. **Guard:** if neither `title` nor `url` is found -> return `None` (skip banners/ads)
6. Extract `raw_attributes` — tries each selector, uses first that returns >=1 element
7. Extract `ubicacion`, `seller_text`, `highlight_text`, `image_url`
8. Derive: `marca`, `modelo` = `_parse_marca_modelo(seller_text, title)`
9. Derive: `ano_raw` = `_extract_ano_raw(raw_attributes)` (regex `\b(19[5-9]\d|20[0-2]\d)\b`)
10. Derive: `condicion` = `_classify_condicion(highlight_text, raw_attributes)`
11. Construct and return `CarListing` (Pydantic validates on init)

#### 4.2.7 Pagination Engine

See §7 for full design rationale. The engine is implemented in `run_pagination_loop()`:

```python
PAGE_SIZE = 48
for current_page in range(1, max_pages + 1):
    offset = (current_page - 1) * PAGE_SIZE + 1
    page_url = f"{clean_base}/_Desde_{offset}" if current_page > 1 else clean_base
    await page.goto(page_url, wait_until="domcontentloaded", timeout=30_000)
    # ... extract + append
    if len(page_listings) < PAGE_SIZE * 0.5:  # less than half a page = last page
        break
```

The loop terminates on three conditions:
- `page.goto()` times out
- No card selector matches within 12 seconds of navigation
- Fewer than 24 cards returned (half the page size — indicates last page)

---

### 4.3 `src/transformers/clean_data.py` — ETL Pipeline

**Responsibility:** Three-phase data persistence and normalisation pipeline (Bronze -> Silver -> Master).

#### 4.3.1 Bronze Layer — `save_bronze()`

- Writes to `data/bronze/raw_{run_id}.jsonl`
- **Idempotent within a run:** on every call, loads existing `listing_id` values from disk into a `set` and skips any incoming listings already in that set
- Each line is a complete, self-contained JSON object via `CarListing.model_dump(mode="json")`
- `default=str` handles `datetime` serialisation

#### 4.3.2 Silver Layer — `transform_bronze_to_silver()`

Full field-level normalisation pipeline (see §6 for step-by-step walkthrough):

| Function | Input | Output |
|---|---|---|
| `_parse_price()` | Raw string (e.g. `"$ 185,000"`) | `float` (e.g. `185000.0`) |
| `_parse_year()` | Attribute list + title | `int` (e.g. `2019`) |
| `_parse_kilometres()` | Attribute list | `float` (e.g. `45000.0`) |
| `_normalise_geo()` | Raw location string | Canonical state (e.g. `"Ciudad de Mexico"`) |
| `_extract_fuel_type()` | Attribute list | `"Gasolina"`, `"Diesel"`, etc. |
| `_extract_transmission()` | Attribute list | `"Automatico"`, `"Manual"`, `"CVT"` |

**Geographic normalisation** uses a 60-entry lookup dict (`GEO_NORMALISATION`) mapping common abbreviations, alternate spellings, and borough names to canonical Mexican state names. Partial matching is applied as a fallback (e.g. `"Cuauhtemoc, Ciudad de Mexico"` -> `"Ciudad de Mexico"` via substring match on `"cuauhtemoc"`).

**`run_date` derivation from `run_id`:** The `run_id` format `daily_20260616_0800` embeds a date. The transformer extracts it via `re.search(r"(\d{8})", run_id)` and formats it as `YYYY-MM-DD`. Falls back to `datetime.now()` for ad-hoc run IDs.

#### 4.3.3 Master Catalog — `merge_to_master()`

See §10 for full design.

#### 4.3.4 `run_etl()` Convenience Wrapper

The single public API called by `main.py`:

```python
def run_etl(listings, run_id=None) -> tuple[pd.DataFrame, pd.DataFrame]:
    bronze_path       = save_bronze(listings, run_id)
    _, silver_df      = transform_bronze_to_silver(bronze_path, run_id)
    master_df         = merge_to_master(silver_df)
    return silver_df, master_df
```

---

### 4.4 `main.py` — Async Orchestrator

**Responsibility:** CLI entry point, logging configuration, browser lifecycle management, and post-run reporting.

#### 4.4.1 CLI Arguments

| Argument | Type | Default | Description |
|---|---|---|---|
| `--max-pages` | `int` | `200` (or `$MAX_PAGES`) | Hard cap on pages to scrape |
| `--headless` | `bool` | `True` | Run browser without UI |
| `--run-id` | `str` | `None` -> auto timestamp | Identifier for this run |
| `--delay-min` | `float` | `1.5` | Minimum inter-page delay (seconds) |
| `--delay-max` | `float` | `3.5` | Maximum inter-page delay (seconds) |

Proxy settings are injected via environment variables:
- `PROXY_SERVER` — proxy URL
- `PROXY_USER` / `PROXY_PASS` — optional credentials

#### 4.4.2 Logging Configuration

`loguru` is configured with two sinks:
1. **stderr** — `INFO` level, colour-coded, for interactive monitoring
2. **File** — `DEBUG` level, `logs/scrape_{run_id}.log`, 50 MB rotation, 14-day retention

#### 4.4.3 Post-Run Summary

After ETL completes, `main.py` logs a structured summary:

```
-- This Run (daily_20260616_0800) -------------------------------------------
  Precio MXN  | min=65,000 | median=350,000 | max=2,800,000 | fill=94%
  Ano         | min=1990 | max=2026 | mode=2022 | fill=91%
  Condicion   | Usado=1,854 | Nuevo=162
  Ubicacion   | fill=72% | top=Ciudad de Mexico=620 | Jalisco=280 | ...
  Card types  | VPP/OEM=162 (8%) | Regular/Usado=1,854 (92%)
  Top marcas  | Nissan=380 | Chevrolet=290 | Toyota=220 | ...
-- Master Catalog (all runs) -------------------------------------------------
  Total unique listings : 8,432
  New this run          : 156
  Runs recorded         : 12
  Date range            : 2026-06-01 -> 2026-06-16
  Master file size      : 4,210 KB
```

#### 4.4.4 Quality Gates

Four thresholds are checked against the silver DataFrame:

| Field | Threshold | Rationale |
|---|---|---|
| `tiene_precio` | >= 90% | Price is the primary analysis target |
| `tiene_ano` | >= 85% | Year drives depreciation analysis |
| `tiene_km` | >= 70% | Mileage is key for used-car valuation |
| `tiene_ubicacion` | >= 40% | Expected low due to VPP null (see §11) |

---

### 4.5 `tests/test_extraction.py` — Test Suite

**Responsibility:** Unit and integration tests for all parser functions and the full ETL pipeline. See §13 for full testing strategy.

---

## 5. Data Model

### 5.1 CarListing (Bronze — Pydantic Schema)

The bronze schema has 15 fields produced by the extraction engine:

| # | Field | Python Type | Nullable | Source | Notes |
|---|---|---|---|---|---|
| 1 | `listing_id` | `Optional[str]` | Yes | URL regex / explicit | Pattern `^MLM\d+$` |
| 2 | `url` | `Optional[str]` | Yes | `a[href]` | Tracking params stripped |
| 3 | `title` | `Optional[str]` | Yes | `h2` / `.poly-component__title` | max 512 chars |
| 4 | `price_raw` | `Optional[str]` | Yes | `.andes-money-amount__fraction` | Raw string with `$`, commas |
| 5 | `precio_numerico` | `Optional[int]` | Yes | `aria-label` on price element | Clean integer, e.g. `625900` |
| 6 | `image_url` | `Optional[str]` | Yes | `img[data-src]` or `img[src]` | May be lazy-loaded |
| 7 | `marca` | `Optional[str]` | Yes | KNOWN_BRANDS allowlist / title | Title-cased |
| 8 | `modelo` | `Optional[str]` | Yes | Title, token after marca | Title-cased |
| 9 | `ano_raw` | `Optional[str]` | Yes | `raw_attributes` regex | 4-digit string |
| 10 | `condicion` | `Optional[str]` | Yes | `_classify_condicion()` | `"Nuevo"` or `"Usado"` or `None` |
| 11 | `ubicacion` | `Optional[str]` | Yes | `.poly-component__location` | `None` for VPP cards |
| 12 | `raw_attributes` | `list[str]` | No | `.poly-attributes_list__item` | All attribute pills verbatim |
| 13 | `page_number` | `int` | No | Loop counter | >= 1 |
| 14 | `scraped_at` | `datetime` | No | `datetime.now(utc)` | UTC timestamp |

### 5.2 Silver Layer Schema (26 fields)

The transformer produces 26 fields from the 15 bronze fields, adding derived, normalised, and QA columns:

| # | Field | Pandas Dtype | Derivation / Source |
|---|---|---|---|
| 1 | `listing_id` | `object` | Pass-through from bronze |
| 2 | `run_date` | `datetime.date` | Extracted from `run_id` (regex `\d{8}`) |
| 3 | `title` | `object` | Strip whitespace |
| 4 | `marca` | `object` | `.str.strip().str.title()` |
| 5 | `modelo` | `object` | `.str.strip().str.title()` |
| 6 | `price_raw` | `object` | Pass-through |
| 7 | `precio` | `Float64` | `precio_numerico` fallback `_parse_price(price_raw)` |
| 8 | `ano` | `Int64` | `ano_raw` fallback `_parse_year(attrs, title)` |
| 9 | `kilometraje` | `Float64` | `_parse_kilometres(raw_attributes)` |
| 10 | `condicion` | `object` | Pass-through (`"Nuevo"` or `"Usado"`) |
| 11 | `combustible` | `object` | `_extract_fuel_type(raw_attributes)` |
| 12 | `transmision` | `object` | `_extract_transmission(raw_attributes)` |
| 13 | `ubicacion` | `object` | `_normalise_geo(ubicacion_raw)` |
| 14 | `ubicacion_raw` | `object` | Raw location merged from `ubicacion` + `location` (legacy) |
| 15 | `url` | `object` | Pass-through |
| 16 | `image_url` | `object` | Pass-through |
| 17 | `raw_attributes` | `object` | Pipe-delimited join: `" | ".join(list)` |
| 18 | `page_number` | `Int64` | `pd.to_numeric(..., errors="coerce")` |
| 19 | `scraped_at` | `datetime64[ns, UTC]` | `pd.to_datetime(..., utc=True)` |
| 20 | `tiene_precio` | `bool` | `precio.notna()` |
| 21 | `tiene_ano` | `bool` | `ano.notna()` |
| 22 | `tiene_km` | `bool` | `kilometraje.notna()` |
| 23 | `tiene_ubicacion` | `bool` | `ubicacion.notna()` |

### 5.3 Master Catalog Additional Fields

The Master Catalog adds three fields on top of the Silver schema:

| # | Field | Dtype | Derivation |
|---|---|---|---|
| 24 | `first_seen` | `datetime64` | `groupby(listing_id)[run_date].min()` |
| 25 | `last_seen` | `datetime64` | `groupby(listing_id)[run_date].max()` |
| 26 | `days_on_market` | `Int64` | `(last_seen - first_seen).dt.days` |

### 5.4 Field Fill Rates (Observed, June 2026)

| Field | Fill Rate | Notes |
|---|---|---|
| `listing_id` | ~100% | Extracted from URL |
| `precio` | ~94% | High — aria-label path very reliable |
| `marca` | ~97% | Title always present |
| `ano` | ~91% | Attribute usually includes year |
| `kilometraje` | ~89% | Attribute usually includes km |
| `condicion` | ~88% | Highlight badge present on most cards |
| `ubicacion` | ~72% | Low due to VPP null (expected) |
| `combustible` | ~0% | Card DOM does not expose fuel type |
| `transmision` | ~0% | Card DOM does not expose transmission |

---

## 6. ETL Pipeline Walkthrough

### 6.1 Step 1 — Scraping (Bronze Input)

`run_pagination_loop()` returns a flat `list[CarListing]`. Each listing is a validated Pydantic object.

### 6.2 Step 2 — Bronze Persistence

```python
path = save_bronze(listings, run_id="daily_20260616_0800")
# Writes: data/bronze/raw_daily_20260616_0800.jsonl
```

**Idempotency mechanism:**

```python
# Before writing, scan existing file for known IDs
if path.exists():
    with path.open("r") as fh:
        for line in fh:
            obj = json.loads(line)
            if lid := obj.get("listing_id"):
                seen_ids.add(lid)

# Only append records not already on disk
with path.open("a") as fh:
    for listing in listings:
        if listing.listing_id in seen_ids:
            continue
        fh.write(json.dumps(listing.model_dump(mode="json"), ...) + "\n")
```

**Sample JSONL line:**
```json
{"listing_id": "MLM1234567890", "url": "https://auto.mercadolibre.com.mx/MLM-1234567890", "title": "Volkswagen Jetta 2019 Trendline", "price_raw": "$ 185,000", "precio_numerico": 185000, "marca": "Volkswagen", "modelo": "Jetta", "ano_raw": "2019", "condicion": "Usado", "ubicacion": "Cuauhtemoc, Ciudad de Mexico", "raw_attributes": ["2019", "45,000 km", "Gasolina", "Automatico"], "page_number": 1, "scraped_at": "2026-06-16T03:15:00Z"}
```

### 6.3 Step 3 — Silver Transformation

`transform_bronze_to_silver(bronze_path, run_id)` loads the JSONL, builds a raw DataFrame, then applies the following pipeline in order:

```
raw_df (JSONL)
   |
   +-- listing_id, url, image_url, page_number, scraped_at  (type-coerced)
   |
   +-- title  (.str.strip())
   |
   +-- precio  = precio_numerico OR _parse_price(price_raw)
   |              uses combine_first() to prefer clean aria-label value
   |
   +-- marca, modelo  (.str.strip().str.title())
   |
   +-- ano  = _parse_year(attrs, title)  -> Int64
   |              tries attributes first, falls back to title
   |
   +-- condicion  (pass-through)
   |
   +-- ubicacion_raw  = ubicacion.combine_first(location)  [legacy compat]
   |   ubicacion     = _normalise_geo(ubicacion_raw)
   |
   +-- kilometraje  = _parse_kilometres(attrs)
   |
   +-- combustible  = _extract_fuel_type(attrs)   [~0% fill -- card-level limitation]
   +-- transmision  = _extract_transmission(attrs) [~0% fill -- card-level limitation]
   |
   +-- raw_attributes  = " | ".join(list)
   |
   +-- run_date  = extracted from run_id via re.search(r"(\d{8})")
   |
   +-- dropna(subset=["listing_id"])
   +-- drop_duplicates(subset=["listing_id"], keep="last")
   |
   +-- QA flags: tiene_precio, tiene_ano, tiene_km, tiene_ubicacion
   |
   +-- column reorder -> persist as .parquet + .csv
```

**Price parsing — `_parse_price(raw)` algorithm:**

```python
# Strip all non-digit, non-comma, non-dot characters
clean = re.sub(r"[^\d,\.]", "", raw)

comma_count = clean.count(",")
dot_count   = clean.count(".")

# Decision tree:
if comma_count >= 1 and dot_count == 0:
    clean = clean.replace(",", "")           # "350,000" -> "350000"
elif dot_count >= 1 and comma_count == 0:
    parts = clean.split(".")
    if all(len(p) == 3 for p in parts[1:]):
        clean = clean.replace(".", "")       # "1.200.000" -> "1200000"
    # else: single decimal dot -> leave as-is
elif comma_count >= 1 and dot_count >= 1:
    clean = clean.replace(",", "")           # "$85,500.50" -> "85500.50"

return float(clean)
```

This handles all five observed ML price formats, including the European dot-thousands variant (`1.200.000`) found in some luxury car listings.

### 6.4 Step 4 — Master Catalog Merge

```python
master_df = merge_to_master(silver_df)
```

See §10 for full master catalog design.

### 6.5 Step 5 — Quality Gate Evaluation

```python
THRESHOLDS = {
    "tiene_precio":    (0.90, "precio"),
    "tiene_ano":       (0.85, "ano"),
    "tiene_km":        (0.70, "kilometraje"),
    "tiene_ubicacion": (0.40, "ubicacion"),
}
for flag, (threshold, col) in THRESHOLDS.items():
    rate = silver_df[flag].mean()
    status = "OK" if rate >= threshold else "WARN"
    logger.info("  {} {:<18} fill={:.0%}  (threshold {:.0%})", status, col, rate, threshold)
```

Gates are **advisory**, not hard failures — the pipeline continues even if a gate is missed, but warnings are logged and surfaced in the summary.

---

## 7. Pagination Design Decision

### 7.1 The Bug Discovery

During initial development, the scraper was pointed at `https://autos.mercadolibre.com.mx` (the root automotive landing page) and configured to click the `"Siguiente"` button. A 200-page run was executed.

**Observed result:** 48 unique records returned. Every "page" returned the same 48 promoted listings.

**Root cause investigation:**

1. `https://autos.mercadolibre.com.mx` is a **showcase landing page**, not a searchable catalog. It displays 48 promoted/featured vehicles without true pagination.
2. The landing page does have `"Siguiente"` button DOM elements — but clicking them loops the same 48 records with different tracking parameters.
3. The true paginated catalog lives at `https://autos.mercadolibre.com.mx/autos`, which uses URL-path offset tokens: `_Desde_1`, `_Desde_49`, `_Desde_97`, etc.

### 7.2 URL-Offset Pagination Mechanics

Mercado Libre's catalog pagination follows a deterministic URL pattern:

| Page | URL | Offset |
|---|---|---|
| 1 | `https://autos.mercadolibre.com.mx/autos` | (none) |
| 2 | `https://autos.mercadolibre.com.mx/autos/_Desde_49` | 49 |
| 3 | `https://autos.mercadolibre.com.mx/autos/_Desde_97` | 97 |
| N | `https://autos.mercadolibre.com.mx/autos/_Desde_{(N-1)*48+1}` | (N-1)x48+1 |

**Offset formula:** `offset = (page - 1) x 48 + 1`

> **Important:** ML uses **1-indexed** offsets. Page 2 starts at record 49, not 48. Page 1 uses no `_Desde_` suffix at all.

### 7.3 Why URL-Offset vs. Button Click

| Criterion | URL-Offset | Button Click |
|---|---|---|
| **Reliability** | Deterministic — always works | Fragile — element may not exist, may be obscured |
| **Resumability** | Yes — can restart at any page | No — requires browsing from page 1 |
| **Speed** | Fast `page.goto()` | Slower — requires click + navigation event |
| **End detection** | Zero cards returned | Disabled button state |
| **DOM dependency** | None for navigation | Requires pagination DOM to exist |
| **Landing-page safe** | No — must use `/autos` URL | Also fails — same problem |

### 7.4 End-of-Catalog Detection

The loop terminates early when fewer than 24 listings are returned (50% of page size):

```python
if len(page_listings) < PAGE_SIZE * 0.5:
    logger.info("Page {} returned only {} cards -- likely last page.", ...)
    break
```

The ML catalog shows approximately 2,016 listings (42 pages at 48 per page), though this number fluctuates as sellers list and delist vehicles.

### 7.5 Implementation Notes

- Any existing `_Desde_N` suffix is stripped from `base_url` before the loop begins, so the function is safe to call with partial URLs.
- The `has_next_page()` and `navigate_to_next_page()` functions remain in the codebase (with selector support) for potential future use on non-`/autos` sub-catalogs (e.g. motorcycles, trucks) that may use button-based pagination.

---

## 8. Anti-Bot Strategy

### 8.1 Threat Model

Mercado Libre MX employs several bot detection layers at the catalog level:

| Detection Method | Description |
|---|---|
| WebDriver flag | `navigator.webdriver === true` in unpatched browsers |
| User-Agent fingerprinting | Headless Chromium UA is distinctive |
| Canvas fingerprinting | Deterministic canvas renders identify bots |
| Timing analysis | Requests arriving at identical intervals |
| HTTP header analysis | Missing headers present in real browsers |
| IP velocity | Many requests from a single IP in a short window |
| Resource loading patterns | Real browsers load images/fonts; scrapers typically don't |

### 8.2 Countermeasures

#### 8.2.1 `playwright-stealth`

The `stealth_async(page)` call from `playwright-stealth>=1.0.6` patches approximately 30 navigator and browser properties that Playwright exposes. This is the primary defence layer.

#### 8.2.2 WebDriver Override

`page.add_init_script()` injects JavaScript before any page script runs:

```javascript
Object.defineProperty(navigator, 'webdriver', { get: () => undefined });
Object.defineProperty(navigator, 'plugins', { get: () => [1,2,3,4,5] });
Object.defineProperty(navigator, 'languages', { get: () => ['es-MX','es','en'] });
window.chrome = { runtime: {} };
```

#### 8.2.3 User-Agent Rotation

8 distinct UAs are randomly selected per browser context (not per page). Contexts are lightweight — one context per run is sufficient for catalog scraping.

#### 8.2.4 Viewport Randomisation

5 viewport sizes are randomly selected per context, frustrating canvas fingerprinting via the resolution dimension.

#### 8.2.5 Locale / Timezone Spoofing

The browser context is created with `locale="es-MX"` and `timezone_id="America/Mexico_City"`, matching the expected user demographic for `autos.mercadolibre.com.mx`.

#### 8.2.6 HTTP Header Spoofing

Extra headers are set at the context level to match a real Chrome browser:
- `Accept-Language: es-MX,es;q=0.9,en-US;q=0.8`
- `Sec-Fetch-Site/Mode/Dest/User` headers (fetch metadata)
- `Upgrade-Insecure-Requests: 1`

#### 8.2.7 Jittered Delays

Inter-page delays use Beta(2, 5) distribution (1.5–3.5s, default). This is non-uniform and unpredictable to timing-based detection.

#### 8.2.8 Resource Blocking

Images, fonts, media, analytics scripts, and ad networks are aborted at the context level. This has the dual benefit of **faster page loads** and **reduced network fingerprint** (real scrapers typically don't load all resources).

Resource blocking is done via `context.route()` patterns (regex for analytics, glob for media types). This runs in the browser engine — ML cannot detect it from the server side.

### 8.3 Current Limitations

- **No IP rotation:** A single IP is used. For high-frequency scraping (multiple runs per day), IP blocking is a risk.
- **No CAPTCHA solving:** If ML serves a CAPTCHA challenge, the scraper will fail silently (no cards extracted -> loop terminates).
- **No session persistence:** Cookies are not saved between runs. Future enhancement: persistent cookie jar.

---

## 9. Quality Gates and Monitoring

### 9.1 Extraction-Time Validation (Pydantic)

Every card is validated by the `CarListing` Pydantic model before being added to the results list. Invalid cards are logged at `WARNING` level and dropped. This prevents malformed data from entering the pipeline.

### 9.2 Bronze-Layer QA

The bronze JSONL file is the raw, unfiltered record. No data is dropped at this stage — even partially extracted cards are preserved for debugging.

### 9.3 Silver-Layer QA Flags

Four boolean flags are computed on every row:

```python
df["tiene_precio"]    = df["precio"].notna()
df["tiene_ano"]      = df["ano"].notna()
df["tiene_km"]        = df["kilometraje"].notna()
df["tiene_ubicacion"] = df["ubicacion"].notna()
```

These flags enable fast downstream filtering and are used directly in quality gate evaluation.

### 9.4 Quality Gate Thresholds

| Gate | Field | Threshold | Basis for Threshold |
|---|---|---|---|
| Price fill | `tiene_precio` | >= 90% | `precio_numerico` via aria-label is highly reliable |
| Year fill | `tiene_ano` | >= 85% | Year is almost always in attribute pills |
| Km fill | `tiene_km` | >= 70% | Some new cars show "0 Km" which may render as 0.0 |
| Location fill | `tiene_ubicacion` | >= 40% | VPP cards have null location by design (~8-15% of catalog) |

### 9.5 Monitoring Outputs

| Output | Location | Retention |
|---|---|---|
| Run log (DEBUG+) | `logs/scrape_{run_id}.log` | 14 days |
| Silver CSV (human-readable) | `data/silver/clean_{run_id}.csv` | Manual |
| Silver Parquet | `data/silver/clean_{run_id}.parquet` | Manual |
| Master catalog | `data/silver/master_catalog.parquet` | Permanent |
| Console summary | stderr | Session only |

### 9.6 Deduplication Reporting

The pipeline logs before/after deduplication counts at both the Silver and Master layers:

```
Dedup | removed 3 duplicates | 2013 records remaining
Master dedup | dropped 0 same-day duplicates | 8,432 rows remain
```

---

## 10. Master Catalog Design

### 10.1 Append Strategy

The master catalog grows with every run. New silver DataFrames are concatenated with the existing master:

```python
combined = pd.concat([master, new_df], ignore_index=True)
```

### 10.2 Key Design

**Key: `(listing_id, run_date)`**

This composite key means the same listing can appear multiple times across runs (once per day it was observed). This design choice enables:
- **Price change tracking:** Same `listing_id` on different `run_date`s can have different `precio` values
- **Listing churn analysis:** Which listings disappeared? Which are new?
- **Days-on-market calculation:** How long has a vehicle been listed?

**Same-day deduplication** is applied to handle accidental double-runs:

```python
combined = combined.drop_duplicates(subset=["listing_id", "run_date"], keep="last")
```

### 10.3 First/Last Seen Tracking

After each append, the pipeline recalculates temporal metadata for **all** listing IDs:

```python
date_stats = (
    combined.groupby("listing_id")["run_date"]
    .agg(first_seen="min", last_seen="max")
    .reset_index()
)
date_stats["days_on_market"] = (
    (date_stats["last_seen"] - date_stats["first_seen"]).dt.days
).astype("Int64")
```

These three columns are dropped from `combined` and re-merged after each run to ensure they are always globally accurate (not just incremental).

### 10.4 Price History

Since the key is `(listing_id, run_date)`, price history is implicit in the master catalog:

```python
# Get price history for a specific listing
history = master[master["listing_id"] == "MLM1234567890"][["run_date", "precio"]]
history.sort_values("run_date")
```

### 10.5 Sorting

The master catalog is sorted descending by `run_date` then ascending by `listing_id`, so the most recent observations appear first:

```python
combined = combined.sort_values(
    ["run_date", "listing_id"], ascending=[False, True]
).reset_index(drop=True)
```

### 10.6 Storage Format

- **Format:** Apache Parquet via `pyarrow` engine
- **Path:** `data/silver/master_catalog.parquet`
- **Encoding:** Default Parquet column encoding (snappy compression is default)
- **Schema enforcement:** Pandas dtypes (`Int64`, `Float64`, `datetime64`) are preserved via PyArrow's type inference

### 10.7 Expected Growth

At ~2,016 listings per run and one run per day:
- **1 run:** ~2,016 rows, ~200 KB Parquet
- **30 runs:** ~60,000 rows (less with dedup), ~4 MB Parquet
- **365 runs:** ~730,000 rows (less with dedup), ~45 MB Parquet

The deduplication means repeated listings don't multiply the size — only the `run_date` x `listing_id` pairs that are genuinely new add rows.

---

## 11. Known Issues and Limitations

### 11.1 `combustible` and `transmision` — 0% Fill at Card Level

**Issue:** The fuel type and transmission fields are empty for 100% of records.

**Root cause:** These attributes are only exposed on the **listing detail page** (the individual vehicle page), not on the catalog card. The card-level DOM only shows year, kilometres, and occasionally condition.

**Workaround:** `_extract_fuel_type()` and `_extract_transmission()` parse the `raw_attributes` list, but these attributes simply aren't present in the cards. The functions are retained for the planned detail-page scraping enhancement.

### 11.2 `ubicacion` — Null for VPP/OEM Cards

**Issue:** ~8–15% of records have `null` ubicacion.

**Root cause (by design):** VPP cards (`/vpp/` URLs) are OEM dealer promotions displayed at a national level. They do not have a geographic location in the card DOM. This is **expected, not a bug.**

**Evidence:** The `test_nuevo_listing_null_ubicacion_passes_etl` test explicitly documents and verifies this behaviour.

**Detection:** VPP listings are identified by their URL path: `if "/vpp/" in url`.

### 11.3 Catalog Size — ~2,016 Listings on 42 Pages

**Issue:** ML's `/autos` catalog shows approximately 2,016 listings (42 pages x 48 per page), significantly fewer than expected for the entire MX used-car market.

**Root cause:** The catalog URL `autos.mercadolibre.com.mx/autos` is not the full automotive inventory — it is a curated view. Filtered sub-catalogs (e.g. `/autos/ford`, `/autos/usados`) may expose additional listings.

**Impact:** The `--max-pages 200` default is intentionally generous — the loop terminates naturally via the empty-page guard.

### 11.4 SEMINUEVO Classification — Fixed Bug

**Issue (Fixed):** A previous version of `_classify_condicion()` checked `"NUEVO" in upper` before `"SEMINUEVO" in upper`, causing all `"SEMINUEVO"` listings to be classified as `"Nuevo"`.

**Fix:** Reordered checks — `USADO`/`SEMINUEVO` are checked **before** `NUEVO`. The word-boundary regex `\bNUEVO\b` provides additional protection.

### 11.5 No Proxy Rotation

**Issue:** The scraper runs from a single IP. At catalog-scale (42 pages, ~126 seconds), this has not triggered blocking. However, multiple daily runs from the same IP may eventually attract rate limiting.

### 11.6 CSS Class Fragility

**Issue:** Mercado Libre periodically renames CSS classes (e.g. `poly-attributes-list__item` -> `poly-attributes_list__item`, hyphen -> underscore). Each rename silently breaks extraction for the affected field.

**Mitigation:** The multi-selector fallback array in `SELECTORS` provides forward/backward compatibility. Adding new selector candidates is straightforward.

---

## 12. Future Improvements

### 12.1 Proxy Rotation

**Current state:** Single IP with stealth.

**Proposed:** Integrate a rotating residential proxy pool (e.g. BrightData, Oxylabs, or Smartproxy). Configuration would be loaded from environment variables:

```python
@dataclass
class ProxyConfig:
    server: str
    username: Optional[str] = None
    password: Optional[str] = None
    rotate_on_each_context: bool = False   # new
    pool: list[str] = field(default_factory=list)  # new
```

**Impact:** Enables multiple daily runs safely. Required before scaling to detail-page scraping (1 request per listing x 2,016 listings).

### 12.2 Detail-Page Scraping for `combustible` and `transmision`

**Current state:** 0% fill on these fields.

**Proposed:** After the catalog pass, perform a second pass that visits each listing's `url` and extracts fuel type and transmission from the detail-page specification table.

```python
async def extract_listing_detail(page: Page, url: str) -> dict:
    await page.goto(url, wait_until="domcontentloaded")
    fuel = await _try_text(page, [".ui-pdp-specs__type--combustible"])
    trans = await _try_text(page, [".ui-pdp-specs__type--transmision"])
    return {"combustible": fuel, "transmision": trans}
```

**Cost:** ~2,016 additional HTTP requests per full run. With a 2s delay: ~67 minutes.

**Recommendation:** Run detail-page scraping as an optional second phase, not part of the main catalog pass. Only enrich listings not already in the master catalog.

### 12.3 Incremental Updates via ML API

**Current state:** Full catalog scrape every run.

**Proposed:** Mercado Libre exposes a public API (`api.mercadolibre.com/sites/MLM/search?category=MLM1744&...`) that returns structured JSON. This would allow incremental fetches of only new/changed listings, eliminating the need for a full browser-based scrape for regular updates.

**Consideration:** The API has rate limits and requires app registration. The browser-based approach has no such restrictions and is less prone to breaking changes.

### 12.4 Airflow Scheduling

**Current state:** `run_daily.sh` shell script invoked by system cron.

**Proposed:** Port the pipeline to an Apache Airflow DAG for dependency tracking, retry logic, SLA monitoring, and historical run visibility:

```python
with DAG("ml_scr_daily", schedule="0 6 * * *") as dag:
    scrape = PythonOperator(task_id="scrape_catalog", python_callable=run_scraper)
    etl    = PythonOperator(task_id="run_etl",        python_callable=run_etl_task)
    qa     = PythonOperator(task_id="quality_gates",  python_callable=evaluate_gates)
    scrape >> etl >> qa
```

### 12.5 Sub-Catalog Coverage

**Current state:** Only `autos.mercadolibre.com.mx/autos` is scraped.

**Proposed:** Extend to sub-catalogs:
- `/camionetas` (pickup trucks/SUVs)
- `/motos` (motorcycles)
- `/camiones` (commercial trucks)
- Brand-specific: `/autos/nissan`, `/autos/volkswagen`, etc.

Each sub-catalog uses the same `_Desde_N` pagination pattern and the same card DOM structure, so the scraper requires only a `base_url` change.

### 12.6 Price Alert System

**Proposed:** Using the master catalog's price history, flag listings where `precio` decreased by >= 10% compared to the previous observation:

```python
price_history = master.sort_values(["listing_id", "run_date"])
price_history["precio_prev"] = price_history.groupby("listing_id")["precio"].shift(1)
price_history["price_drop_pct"] = (
    (price_history["precio"] - price_history["precio_prev"])
    / price_history["precio_prev"]
)
alerts = price_history[price_history["price_drop_pct"] < -0.10]
```

### 12.7 Data Validation with Great Expectations

**Proposed:** Integrate Great Expectations for declarative data quality contracts on the silver layer. This would replace the ad-hoc quality gate system with versioned, auditable expectations.

---

## 13. Testing Strategy

### 13.1 Overview

The test suite (`tests/test_extraction.py`) contains **80 unit and integration tests** across 10 test classes. All tests use `pytest` with `monkeypatch` for dependency injection and `tmp_path` for isolated filesystem operations.

### 13.2 Test Class Structure

| Class | Tests | Coverage Target |
|---|---|---|
| `TestCarListing` | 8 | Pydantic model validation, URL cleaning, ID derivation |
| `TestPriceParser` | 10 | `_parse_price()` — all 5 ML price formats + edge cases |
| `TestYearParser` | 6 | `_parse_year()` — attrs vs title priority, date ranges |
| `TestKmParser` | 7 | `_parse_kilometres()` — formats, `0 Km` -> `0.0` |
| `TestGeoNormalisation` | 7 | `_normalise_geo()` — abbreviations, partial match, null |
| `TestCondicionClassifier` | 9 | `_classify_condicion()` — SEMINUEVO bug, badge vs attrs |
| `TestMarcaModeloParser` | 6 | `_parse_marca_modelo()` — VPP vs used-car, edge cases |
| `TestAnoExtractor` | 5 | `_extract_ano_raw()` — position-independent year finding |
| `TestAttributeClassifiers` | 9 | Fuel type + transmission parsing |
| `TestETLPipeline` | 10 | Full pipeline integration: Bronze->Silver, dedup, QA flags, VPP handling |

### 13.3 Fixture Patterns

Three fixtures are shared across integration tests:

```python
@pytest.fixture
def sample_listing() -> CarListing:
    """Complete used-car listing with all fields populated."""
    return CarListing(
        listing_id="MLM1234567890",
        raw_attributes=["2019", "45,000 km", "Gasolina", "Automatico"],
        ...
    )

@pytest.fixture
def nuevo_listing() -> CarListing:
    """VPP/OEM new-car listing -- ubicacion=None, condicion=Nuevo."""
    return CarListing(
        listing_id="MLM9999999999",
        url="https://www.mercadolibre.com.mx/vpp/MLM-9999999999-nissan-urvan_JM",
        ubicacion=None,   # <- documented null
        ...
    )

@pytest.fixture
def bronze_jsonl(tmp_path, sample_listing) -> Path:
    """Minimal JSONL file for ETL pipeline tests."""
    path = tmp_path / "raw_test.jsonl"
    path.write_text(json.dumps(sample_listing.model_dump(mode="json")) + "\n")
    return path
```

### 13.4 Monkeypatching for Filesystem Isolation

ETL pipeline tests use `monkeypatch` to redirect `BRONZE_DIR` and `SILVER_DIR` to `tmp_path`, ensuring tests never write to the production data directory:

```python
def test_save_bronze_creates_file(self, tmp_path, sample_listing, monkeypatch):
    monkeypatch.setattr("src.transformers.clean_data.BRONZE_DIR", tmp_path)
    path = save_bronze([sample_listing], run_id="test_run")
    assert path.exists()
```

### 13.5 Parametrised Tests

Parser tests use `@pytest.mark.parametrize` extensively to cover multiple input formats in a single test function:

```python
@pytest.mark.parametrize("raw, expected", [
    ("$ 185,000",    185000.0),
    ("1.200.000",    1200000.0),   # European dot-thousands
    ("$85,500.50",   85500.50),    # Mixed comma/dot
    ("",             None),
    ("consultar",    None),
])
def test_parse_price(self, raw, expected):
    assert _parse_price(raw) == expected
```

### 13.6 Key Integration Test: VPP Null Location

The test `test_nuevo_listing_null_ubicacion_passes_etl` documents that VPP card null-`ubicacion` is **expected behaviour**, not a bug:

```python
def test_nuevo_listing_null_ubicacion_passes_etl(self, tmp_path, nuevo_listing, monkeypatch):
    """VPP/OEM listings have null ubicacion -- ETL must not crash or drop the row."""
    path = save_bronze([nuevo_listing], run_id="test_nuevo")
    _, df = transform_bronze_to_silver(path, run_id="test_nuevo")
    assert len(df) == 1
    assert df.iloc[0]["ubicacion"] is None or pd.isna(df.iloc[0]["ubicacion"])
    assert df.iloc[0]["condicion"] == "Nuevo"
```

### 13.7 Running Tests

```bash
# Full suite
pytest tests/ -v

# Specific class
pytest tests/test_extraction.py::TestPriceParser -v

# With coverage
pytest tests/ --cov=src --cov-report=term-missing
```

### 13.8 What is NOT Tested (Integration/E2E)

The following are excluded from the unit test suite due to their dependency on a live browser and network:

| Scenario | Reason excluded |
|---|---|
| `run_pagination_loop()` end-to-end | Requires live ML website + Chromium |
| `BrowserManager` lifecycle | Requires Playwright install |
| CAPTCHA handling | Cannot be reproduced reliably |
| CSS selector validity against live DOM | DOM changes frequently |

**Recommended approach for E2E:** Run `main.py --max-pages 1 --headed` manually and inspect the log output and silver CSV before each production deployment.

---

## Appendix A: Environment Variables

| Variable | Default | Description |
|---|---|---|
| `MAX_PAGES` | `200` | Override for `--max-pages` CLI arg |
| `PROXY_SERVER` | _(none)_ | Proxy URL (e.g. `http://proxy:8080`) |
| `PROXY_USER` | _(none)_ | Proxy username |
| `PROXY_PASS` | _(none)_ | Proxy password |

---

## Appendix B: Dependency Versions

| Package | Version Constraint | Purpose |
|---|---|---|
| `playwright` | `>=1.44.0,<2.0.0` | Browser automation |
| `playwright-stealth` | `>=1.0.6,<2.0.0` | Bot detection evasion |
| `pydantic` | `>=2.7.0,<3.0.0` | Schema validation |
| `pandas` | `>=2.2.0,<3.0.0` | Data processing |
| `numpy` | `>=1.26.0,<2.0.0` | Numeric operations |
| `pyarrow` | (via pandas) | Parquet I/O |
| `loguru` | `>=0.7.2,<1.0.0` | Structured logging |
| `httpx` | `>=0.27.0,<1.0.0` | HTTP utilities |
| `tenacity` | `>=8.3.0,<10.0.0` | Retry decorator |
| `python-dotenv` | `>=1.0.0,<2.0.0` | `.env` file loading |
| `pyyaml` | `>=6.0.1,<7.0.0` | Config file parsing |
| `pytest` | `>=8.2.0,<9.0.0` | Test runner |
| `pytest-asyncio` | `>=0.23.0,<1.0.0` | Async test support |
| `pytest-mock` | `>=3.14.0,<4.0.0` | Mocking utilities |
| `ruff` | `>=0.4.0` | Linting |

---

## Appendix C: Pagination State Machine

```mermaid
stateDiagram-v2
    [*] --> Page1 : base_url (no _Desde_)
    Page1 --> ExtractCards : wait_for_selector 12s
    ExtractCards --> CheckCount : count listings
    CheckCount --> EndOfCatalog : 0 listings OR under 24 listings
    CheckCount --> HumanDelay : 24 or more listings
    HumanDelay --> NextPage : Beta(2,5) delay 1.5-3.5s
    NextPage --> ExtractCards : goto base_url/_Desde_N
    NextPage --> Timeout : page.goto over 30s
    Timeout --> [*]
    EndOfCatalog --> ETL : all_listings
    ETL --> [*]
```

---

*End of Software Design Document*

*Document path: `/Users/victordaniel/ML_SCR/docs/SDD.md`*
