"""
src/transformers/clean_data.py — Bronze → Silver ETL Transformer
=================================================================
Responsibilities:
  • Bronze layer:  Persist raw CarListing payloads as JSON Lines (.jsonl)
  • Silver layer:  Pandas-based normalization pipeline
                   - Parse prices to float
                   - Extract manufacturing year (int)
                   - Extract kilometres (float)
                   - Map geographic entities
                   - Deduplicate on listing_id
                   - Output clean Parquet + CSV
"""

from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path
from typing import Optional

import pandas as pd
from loguru import logger

from src.scraper.extraction import CarListing


# ═══════════════════════════════════════════════════════════════════════════════
# ① Constants
# ═══════════════════════════════════════════════════════════════════════════════

BRONZE_DIR  = Path("data/bronze")
SILVER_DIR  = Path("data/silver")
MASTER_FILE = Path("data/silver/master_catalog.parquet")  # cumulative dataset

# Regexp helpers
_RE_DIGITS_ONLY = re.compile(r"[\d,\.]+")
_RE_YEAR = re.compile(r"\b(19[5-9]\d|20[0-2]\d)\b")   # 1950–2029
_RE_KM = re.compile(r"([\d,\.]+)\s*(km|kms|kilómetros)", re.IGNORECASE)
_RE_PRICE = re.compile(r"[\d,\.]+")


# ── Mexican state normalization map ───────────────────────────────────────────
# Maps common abbreviations / alternate spellings → canonical state name.
GEO_NORMALISATION: dict[str, str] = {
    "cdmx": "Ciudad de México",
    "df": "Ciudad de México",
    "distrito federal": "Ciudad de México",
    "ciudad de mexico": "Ciudad de México",
    "ciudad de méxico": "Ciudad de México",
    "benito juárez": "Ciudad de México",
    "benito juarez": "Ciudad de México",
    "benito juárez - distrito federal": "Ciudad de México",
    "cuauhtémoc": "Ciudad de México",
    "cuauhtemoc": "Ciudad de México",
    "miguel hidalgo": "Ciudad de México",
    "álvaro obregón": "Ciudad de México",
    "coyoacán": "Ciudad de México",
    "iztapalapa": "Ciudad de México",
    "jalisco": "Jalisco",
    "jal": "Jalisco",
    "guadalajara": "Jalisco",
    "nuevo leon": "Nuevo León",
    "nuevo león": "Nuevo León",
    "nl": "Nuevo León",
    "monterrey": "Nuevo León",
    "estado de mexico": "Estado de México",
    "estado de méxico": "Estado de México",
    "edomex": "Estado de México",
    "puebla": "Puebla",
    "pue": "Puebla",
    "queretaro": "Querétaro",
    "querétaro": "Querétaro",
    "qro": "Querétaro",
    "guanajuato": "Guanajuato",
    "gto": "Guanajuato",
    "veracruz": "Veracruz",
    "ver": "Veracruz",
    "baja california": "Baja California",
    "bc": "Baja California",
    "tijuana": "Baja California",
    "sonora": "Sonora",
    "son": "Sonora",
    "chihuahua": "Chihuahua",
    "chih": "Chihuahua",
    "coahuila": "Coahuila",
    "coah": "Coahuila",
    "tamaulipas": "Tamaulipas",
    "tamps": "Tamaulipas",
    "sinaloa": "Sinaloa",
    "sin": "Sinaloa",
    "yucatan": "Yucatán",
    "yucatán": "Yucatán",
    "yuc": "Yucatán",
}


# ═══════════════════════════════════════════════════════════════════════════════
# ② Bronze Layer — Raw JSONL Writer
# ═══════════════════════════════════════════════════════════════════════════════

def _build_bronze_path(run_id: str) -> Path:
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    return BRONZE_DIR / f"raw_{run_id}.jsonl"


def save_bronze(listings: list[CarListing], run_id: str) -> Path:
    """
    Append raw listings to a partitioned JSONL file.
    Each line is a complete, self-contained JSON object.
    Idempotent: if the file already exists, appends without duplicating.

    Args:
        listings:  Validated CarListing objects from the extraction engine.
        run_id:    Unique run identifier (e.g. timestamp string).

    Returns:
        Path to the written JSONL file.
    """
    path = _build_bronze_path(run_id)
    seen_ids: set[str] = set()

    # Load existing IDs to avoid duplicates within the same run
    if path.exists():
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                try:
                    obj = json.loads(line)
                    if lid := obj.get("listing_id"):
                        seen_ids.add(lid)
                except json.JSONDecodeError:
                    pass

    new_count = 0
    with path.open("a", encoding="utf-8") as fh:
        for listing in listings:
            lid = listing.listing_id or ""
            if lid and lid in seen_ids:
                continue  # idempotent skip
            row = listing.model_dump(mode="json")
            fh.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")
            if lid:
                seen_ids.add(lid)
            new_count += 1

    logger.info("Bronze | run={} | +{} records → {}", run_id, new_count, path)
    return path


# ═══════════════════════════════════════════════════════════════════════════════
# ③ Silver Layer — Normalisation Helpers
# ═══════════════════════════════════════════════════════════════════════════════

def _parse_price(raw: Optional[str]) -> Optional[float]:
    """
    Convert a raw price string → float (Mexican Peso).

    Handles all observed ML formats:
      '$ 185,000'   → 185000.0   (comma = thousands sep)
      '350,000'     → 350000.0
      '842,900'     → 842900.0   (no $ prefix)
      '1.200.000'   → 1200000.0  (dot = thousands sep, seen in some listings)
      '$85,500.50'  → 85500.50   (comma=thousands, dot=decimal)
      '85000'       → 85000.0    (plain integer)
    """
    if not raw:
        return None
    # Strip everything that isn't digit, comma, or dot
    clean = re.sub(r"[^\d,\.]", "", raw)
    if not clean:
        return None

    comma_count = clean.count(",")
    dot_count   = clean.count(".")

    if comma_count == 0 and dot_count == 0:
        # Plain integer: '85000'
        pass
    elif comma_count >= 1 and dot_count == 0:
        # Comma-only: thousands separator → remove commas
        # e.g. '350,000' or '1,200,000'
        clean = clean.replace(",", "")
    elif dot_count >= 1 and comma_count == 0:
        # Dot-only — could be thousands OR decimal
        parts = clean.split(".")
        if all(len(p) == 3 for p in parts[1:]):
            # All dot-separated groups are 3 digits → thousands separator
            # e.g. '1.200.000' or '842.900'
            clean = clean.replace(".", "")
        # else: single dot as decimal → leave as-is
    elif comma_count >= 1 and dot_count >= 1:
        # Mixed: comma=thousands, dot=decimal  e.g. '$85,500.50'
        clean = clean.replace(",", "")

    try:
        return float(clean)
    except (ValueError, TypeError):
        return None


def _parse_year(attributes: list[str], title: Optional[str] = None) -> Optional[int]:
    """
    Extract the manufacturing year (4-digit integer) from attribute strings
    or, as fallback, from the listing title.
    Priority: attributes list → title.
    """
    sources = list(attributes) + ([title] if title else [])
    for text in sources:
        if not text:
            continue
        match = _RE_YEAR.search(str(text))
        if match:
            return int(match.group(1))
    return None


def _parse_kilometres(attributes: list[str]) -> Optional[float]:
    """
    Extract odometer reading from attribute strings.

    Handles:
      '45,000 km'   → 45000.0
      '0 Km'        → 0.0       ← new-car case (was returning None)
      '120000km'    → 120000.0
      '8.500 kms'   → 8500.0
      '35000 kilómetros' → 35000.0
    """
    _RE_KM_FULL = re.compile(
        r"([\d][\d,\.]*(?:[\d])?)\s*(km|kms|kilómetros)",
        re.IGNORECASE,
    )
    for text in attributes:
        if not text:
            continue
        match = _RE_KM_FULL.search(str(text))
        if match:
            raw_num = match.group(1).replace(",", "").replace(".", "")
            try:
                return float(raw_num)
            except ValueError:
                pass
    return None


def _normalise_geo(location) -> Optional[str]:
    """
    Map a raw location string to its canonical Mexican state name.
    Falls back to the original value if no match found.
    Accepts str, None, or pandas NaN without crashing.
    """
    import pandas as _pd
    if location is None or (isinstance(location, float) and _pd.isna(location)):
        return None
    if not isinstance(location, str) or not location.strip():
        return None
    loc_lower = location.lower().strip()
    # Direct lookup
    if loc_lower in GEO_NORMALISATION:
        return GEO_NORMALISATION[loc_lower]
    # Partial match (e.g. 'Cuauhtémoc, Ciudad de México')
    for key, canonical in GEO_NORMALISATION.items():
        if key in loc_lower:
            return canonical
    return location.strip()


def _extract_fuel_type(attributes: list[str]) -> Optional[str]:
    """Pull fuel type from raw attribute strings."""
    fuel_keywords = {
        "gasolina": "Gasolina",
        "diesel": "Diésel",
        "diésel": "Diésel",
        "eléctrico": "Eléctrico",
        "electrico": "Eléctrico",
        "híbrido": "Híbrido",
        "hibrido": "Híbrido",
        "gas": "Gas LP",
        "gas lp": "Gas LP",
    }
    for text in attributes:
        lower = str(text).lower()
        for kw, label in fuel_keywords.items():
            if kw in lower:
                return label
    return None


def _extract_transmission(attributes: list[str]) -> Optional[str]:
    """Pull transmission type from raw attributes."""
    for text in attributes:
        lower = str(text).lower()
        if "automático" in lower or "automatico" in lower or "automatic" in lower:
            return "Automático"
        if "manual" in lower:
            return "Manual"
        if "cvt" in lower:
            return "CVT"
        if "doble embrague" in lower or "dct" in lower:
            return "Doble embrague"
    return None


# ═══════════════════════════════════════════════════════════════════════════════
# ④ Silver Layer — Full Normalisation Pipeline
# ═══════════════════════════════════════════════════════════════════════════════

def transform_bronze_to_silver(
    bronze_path: Path,
    run_id: str,
) -> tuple[Path, pd.DataFrame]:
    """
    Read a JSONL bronze file, normalise all fields, deduplicate on listing_id,
    and persist the silver layer as both Parquet and CSV.

    Args:
        bronze_path:  Path to the .jsonl file from save_bronze().
        run_id:       Matching run identifier for output file naming.

    Returns:
        Tuple of (silver_parquet_path, silver_dataframe).
    """
    SILVER_DIR.mkdir(parents=True, exist_ok=True)

    if not bronze_path.exists():
        raise FileNotFoundError(f"Bronze file not found: {bronze_path}")

    # ── Read JSONL ────────────────────────────────────────────────────────────
    records: list[dict] = []
    with bronze_path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError as exc:
                    logger.warning("Malformed JSONL line skipped: {}", exc)

    if not records:
        logger.warning("Bronze file is empty: {}", bronze_path)
        return SILVER_DIR / f"clean_{run_id}.parquet", pd.DataFrame()

    raw_df = pd.DataFrame(records)
    logger.info("Silver transform | input rows={}", len(raw_df))

    # ── Identity & URL ────────────────────────────────────────────────────────
    df = pd.DataFrame()
    df["listing_id"] = raw_df.get("listing_id", pd.Series(dtype="object"))
    df["url"]        = raw_df.get("url",        pd.Series(dtype="object"))
    df["image_url"]  = raw_df.get("image_url",  pd.Series(dtype="object"))
    df["page_number"] = pd.to_numeric(
        raw_df.get("page_number", pd.Series(dtype="object")), errors="coerce"
    ).astype("Int64")
    df["scraped_at"] = pd.to_datetime(
        raw_df.get("scraped_at"), errors="coerce", utc=True
    )

    # ── Safely unpack raw_attributes list ────────────────────────────────────
    attrs_col = raw_df.get(
        "raw_attributes",
        pd.Series([[] for _ in range(len(raw_df))]),
    )
    attrs_col = attrs_col.apply(lambda x: x if isinstance(x, list) else [])

    # ══════════════════════════════════════════════════════════════════════════
    # TÍTULO
    # ══════════════════════════════════════════════════════════════════════════
    df["title"] = raw_df.get("title", pd.Series(dtype="object")).str.strip()

    # ══════════════════════════════════════════════════════════════════════════
    # PRECIO — three representations
    # ══════════════════════════════════════════════════════════════════════════
    df["price_raw"]       = raw_df.get("price_raw",       pd.Series(dtype="object"))
    # precio_numerico: prefer the clean int from aria-label; fall back to parsing price_raw
    precio_num_raw = pd.to_numeric(
        raw_df.get("precio_numerico", pd.Series(dtype="object")),
        errors="coerce",
    )
    fallback_price = df["price_raw"].apply(_parse_price)
    # Explicit dtype prevents combine_first FutureWarning on empty series
    precio_num_filled = precio_num_raw.astype("Float64")
    fallback_filled   = fallback_price.astype("Float64")
    df["precio"] = precio_num_filled.combine_first(fallback_filled)

    # ══════════════════════════════════════════════════════════════════════════
    # MARCA  (pass-through from extractor; already title-cased)
    # ══════════════════════════════════════════════════════════════════════════
    df["marca"] = raw_df.get("marca", pd.Series(dtype="object")).str.strip().str.title()

    # ══════════════════════════════════════════════════════════════════════════
    # MODELO (pass-through; already title-cased)
    # ══════════════════════════════════════════════════════════════════════════
    df["modelo"] = raw_df.get("modelo", pd.Series(dtype="object")).str.strip().str.title()

    # ══════════════════════════════════════════════════════════════════════════
    # AÑO — prefer año_raw (already extracted), fall back to attrs / title
    # ══════════════════════════════════════════════════════════════════════════
    año_from_extractor = pd.to_numeric(
        raw_df.get("año_raw", pd.Series(dtype="object")), errors="coerce"
    ).astype("Float64")
    año_fallback = pd.array(
        [_parse_year(attrs, title)
         for attrs, title in zip(attrs_col, df["title"])],
        dtype="Int64",
    )
    año_fallback_f = pd.Series(año_fallback, dtype="Float64")
    df["año"] = año_from_extractor.combine_first(año_fallback_f).astype("Int64")

    # ══════════════════════════════════════════════════════════════════════════
    # CONDICION — pass-through ('Nuevo' / 'Usado')
    # ══════════════════════════════════════════════════════════════════════════
    df["condicion"] = raw_df.get("condicion", pd.Series(dtype="object")).str.strip()

    # ══════════════════════════════════════════════════════════════════════════
    # UBICACION — normalise to canonical state if possible
    # ══════════════════════════════════════════════════════════════════════════
    ubicacion_raw = raw_df.get("ubicacion", pd.Series(dtype="object"))
    # Also check legacy 'location' field from old bronze files
    location_raw  = raw_df.get("location",  pd.Series(dtype="object"))
    df["ubicacion_raw"] = ubicacion_raw.combine_first(location_raw).str.strip()
    df["ubicacion"]     = df["ubicacion_raw"].apply(_normalise_geo)

    # ══════════════════════════════════════════════════════════════════════════
    # KILOMETRES (parsed from raw_attributes)
    # ══════════════════════════════════════════════════════════════════════════
    df["kilometraje"] = attrs_col.apply(_parse_kilometres)

    # ══════════════════════════════════════════════════════════════════════════
    # ADDITIONAL DERIVED FIELDS (fuel, transmission)
    # ══════════════════════════════════════════════════════════════════════════
    df["combustible"]  = attrs_col.apply(_extract_fuel_type)
    df["transmision"]  = attrs_col.apply(_extract_transmission)

    # Keep raw attributes as a pipe-delimited string for traceability
    df["raw_attributes"] = attrs_col.apply(lambda lst: " | ".join(lst))

    # ── Deduplication on listing_id ───────────────────────────────────────────
    pre_dedup = len(df)
    df = df.dropna(subset=["listing_id"])
    df = df.drop_duplicates(subset=["listing_id"], keep="last")
    post_dedup = len(df)
    logger.info(
        "Dedup | removed {} duplicates | {} records remaining",
        pre_dedup - post_dedup,
        post_dedup,
    )

    # ── Data quality flags ────────────────────────────────────────────────────
    df["tiene_precio"]    = df["precio"].notna()
    df["tiene_año"]      = df["año"].notna()
    df["tiene_km"]        = df["kilometraje"].notna()
    df["tiene_ubicacion"] = df["ubicacion"].notna()

    # ── run_date — the calendar date this run was executed (YYYY-MM-DD) ─────────
    # Derived from run_id (e.g. 'daily_20260616_0800' → '2026-06-16')
    # Falls back to today's date if the run_id has no embedded date.
    _date_match = re.search(r"(\d{8})", run_id or "")
    if _date_match:
        _raw = _date_match.group(1)           # '20260616'
        run_date_str = f"{_raw[:4]}-{_raw[4:6]}-{_raw[6:8]}"  # '2026-06-16'
    else:
        run_date_str = datetime.now().strftime("%Y-%m-%d")
    df["run_date"] = pd.to_datetime(run_date_str).date()

    # ── Final column ordering (Spanish-first, logical grouping) ──────────────
    column_order = [
        # Identity
        "listing_id",
        # Run metadata (when this record was captured)
        "run_date",
        # Descriptive
        "title", "marca", "modelo",
        # Price
        "price_raw", "precio",
        # Vehicle attributes
        "año", "kilometraje", "condicion", "combustible", "transmision",
        # Geography
        "ubicacion", "ubicacion_raw",
        # Media & source
        "url", "image_url",
        # Raw dump
        "raw_attributes",
        # Pagination / scrape metadata
        "page_number", "scraped_at",
        # QA
        "tiene_precio", "tiene_año", "tiene_km", "tiene_ubicacion",
    ]
    df = df[[c for c in column_order if c in df.columns]]

    # ── Persist ───────────────────────────────────────────────────────────────
    parquet_path = SILVER_DIR / f"clean_{run_id}.parquet"
    csv_path     = SILVER_DIR / f"clean_{run_id}.csv"

    df.to_parquet(parquet_path, index=False, engine="pyarrow")
    df.to_csv(csv_path, index=False, encoding="utf-8-sig")  # utf-8-sig for Excel compat

    logger.success(
        "Silver persisted | rows={} | parquet={} | csv={}",
        len(df),
        parquet_path.name,
        csv_path.name,
    )
    return parquet_path, df


# ═══════════════════════════════════════════════════════════════════════════════
# ⑥ Master Catalog — cumulative append with first/last seen tracking
# ═══════════════════════════════════════════════════════════════════════════════

def merge_to_master(new_df: pd.DataFrame) -> pd.DataFrame:
    """
    Append a silver-layer DataFrame into the cumulative master catalog.

    Strategy
    --------
    • Key         : (listing_id, run_date) — same listing can appear on
                    multiple run dates (price changes, still listed).
    • New records : appended immediately.
    • Repeats     : same (listing_id, run_date) pair is kept only once (last wins).
    • first_seen  : earliest run_date this listing_id was ever captured.
    • last_seen   : most recent run_date this listing_id appeared.
    • days_on_market : last_seen − first_seen in days.

    The master file grows with every run and is the single source of truth
    for historical analysis, price trend tracking, and ML feature engineering.

    Returns
    -------
    Full updated master DataFrame (also saved to MASTER_FILE).
    """
    MASTER_FILE.parent.mkdir(parents=True, exist_ok=True)

    # ── Load existing master (or start fresh) ─────────────────────────────────
    if MASTER_FILE.exists():
        master = pd.read_parquet(MASTER_FILE)
        logger.info("Master catalog loaded | existing rows={:,}", len(master))
    else:
        master = pd.DataFrame()
        logger.info("Master catalog not found — creating fresh.")

    # ── Combine new + existing, deduplicate on (listing_id, run_date) ─────────
    combined = pd.concat([master, new_df], ignore_index=True)
    combined["run_date"] = pd.to_datetime(combined["run_date"])

    before = len(combined)
    combined = combined.drop_duplicates(subset=["listing_id", "run_date"], keep="last")
    logger.info(
        "Master dedup | dropped {} same-day duplicates | {:,} rows remain",
        before - len(combined), len(combined),
    )

    # ── Compute first_seen / last_seen / days_on_market per listing_id ────────
    date_stats = (
        combined.groupby("listing_id")["run_date"]
        .agg(first_seen="min", last_seen="max")
        .reset_index()
    )
    date_stats["days_on_market"] = (
        (date_stats["last_seen"] - date_stats["first_seen"]).dt.days
    ).astype("Int64")

    for col in ("first_seen", "last_seen", "days_on_market"):
        if col in combined.columns:
            combined = combined.drop(columns=[col])

    combined = combined.merge(date_stats, on="listing_id", how="left")

    # ── Sort: newest run_date first ────────────────────────────────────────────
    combined = combined.sort_values(
        ["run_date", "listing_id"], ascending=[False, True]
    ).reset_index(drop=True)

    # ── Persist ────────────────────────────────────────────────────────────────
    combined.to_parquet(MASTER_FILE, index=False, engine="pyarrow")

    # Report how many are genuinely new
    old_ids  = set(master["listing_id"]) if len(master) else set()
    new_ids  = set(new_df["listing_id"]) - old_ids
    seen_again = set(new_df["listing_id"]) & old_ids

    logger.success(
        "Master updated | total={:,} rows | ✅ brand-new={} | ↺ seen-again={} | run_date={}",
        len(combined),
        len(new_ids),
        len(seen_again),
        new_df["run_date"].iloc[0] if len(new_df) else "?",
    )
    return combined


# ═══════════════════════════════════════════════════════════════════════════════
# ⑦ Convenience wrapper — run full pipeline from listings list
# ═══════════════════════════════════════════════════════════════════════════════

def run_etl(
    listings: list[CarListing],
    run_id: Optional[str] = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    High-level entry point:
      save bronze → transform to silver → merge into master → return both.

    Args:
        listings : Output from run_pagination_loop().
        run_id   : Optional label; auto-generates timestamp if omitted.

    Returns:
        (silver_df, master_df)
        silver_df : This run's cleaned records only.
        master_df : Full cumulative catalog (all historical runs merged).
    """
    if not run_id:
        run_id = datetime.now().strftime("%Y%m%d_%H%M%S")

    bronze_path          = save_bronze(listings, run_id)
    _, silver_df         = transform_bronze_to_silver(bronze_path, run_id)
    master_df            = merge_to_master(silver_df)
    return silver_df, master_df
