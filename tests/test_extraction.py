"""
tests/test_extraction.py — Unit tests for the extraction + transformer modules
Updated to match renamed silver columns and new schema fields.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest
import pandas as pd

from src.scraper.extraction import (
    CarListing,
    _classify_condicion,
    _parse_marca_modelo,
    _extract_año_raw,
)
from src.transformers.clean_data import (
    _parse_price,
    _parse_year,
    _parse_kilometres,
    _normalise_geo,
    _extract_fuel_type,
    _extract_transmission,
    save_bronze,
    transform_bronze_to_silver,
)


# ═══════════════════════════════════════════════════════════════════════════════
# Fixtures
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.fixture
def sample_listing() -> CarListing:
    """Complete listing with all new fields populated — mirrors a real used-car card."""
    return CarListing(
        listing_id="MLM1234567890",
        url="https://auto.mercadolibre.com.mx/MLM-1234567890",
        title="Volkswagen Jetta 2019 Trendline",
        price_raw="$ 185,000",
        precio_numerico=185000,
        marca="Volkswagen",
        modelo="Jetta",
        año_raw="2019",
        condicion="Usado",
        ubicacion="Cuauhtémoc, Ciudad de México",
        raw_attributes=["2019", "45,000 km", "Gasolina", "Automático"],
        page_number=1,
    )


@pytest.fixture
def nuevo_listing() -> CarListing:
    """New-car (VPP) listing — ubicacion is null, condicion is Nuevo."""
    return CarListing(
        listing_id="MLM9999999999",
        url="https://www.mercadolibre.com.mx/vpp/MLM-9999999999-nissan-urvan_JM",
        title="Nissan Urvan 2.5 Panel Amplia Mt",
        price_raw="$ 625,900",
        precio_numerico=625900,
        marca="Nissan",
        modelo="Urvan",
        año_raw="2026",
        condicion="Nuevo",
        ubicacion=None,          # ← expected null for VPP/OEM listings
        raw_attributes=["2026", "0 Km"],
        page_number=1,
    )


@pytest.fixture
def bronze_jsonl(tmp_path: Path, sample_listing: CarListing) -> Path:
    """Write a minimal JSONL file to tmp_path and return its path."""
    path = tmp_path / "raw_test.jsonl"
    row = sample_listing.model_dump(mode="json")
    path.write_text(json.dumps(row, ensure_ascii=False, default=str) + "\n", encoding="utf-8")
    return path


@pytest.fixture
def mixed_bronze_jsonl(tmp_path: Path, sample_listing: CarListing, nuevo_listing: CarListing) -> Path:
    """JSONL with both a used car (has ubicacion) and a new car (no ubicacion)."""
    path = tmp_path / "raw_mixed.jsonl"
    rows = [
        json.dumps(sample_listing.model_dump(mode="json"), default=str),
        json.dumps(nuevo_listing.model_dump(mode="json"), default=str),
    ]
    path.write_text("\n".join(rows) + "\n", encoding="utf-8")
    return path


# ═══════════════════════════════════════════════════════════════════════════════
# ① Pydantic Schema Tests
# ═══════════════════════════════════════════════════════════════════════════════

class TestCarListing:
    def test_listing_id_derived_from_url(self):
        listing = CarListing(url="https://example.com/MLM-9876543210_some-slug")
        assert listing.listing_id == "MLM9876543210"

    def test_url_hash_fragment_stripped(self):
        """ML uses # as tracking delimiter — must strip the fragment."""
        listing = CarListing(
            url="https://www.mercadolibre.com.mx/vpp/MLM-123_JM"
                "#polycard_client=search-desktop&tracking_id=abc"
        )
        assert "#" not in (listing.url or "")
        assert "tracking_id" not in (listing.url or "")

    def test_url_query_params_stripped(self):
        listing = CarListing(url="https://example.com/MLM-1?track=abc&ref=xyz")
        assert "?" not in (listing.url or "")

    def test_valid_listing_passes(self, sample_listing):
        assert sample_listing.listing_id == "MLM1234567890"
        assert sample_listing.page_number == 1

    def test_new_fields_present_on_schema(self, sample_listing):
        """Verify all new fields are accessible on the model."""
        assert sample_listing.marca == "Volkswagen"
        assert sample_listing.modelo == "Jetta"
        assert sample_listing.año_raw == "2019"
        assert sample_listing.condicion == "Usado"
        assert sample_listing.ubicacion == "Cuauhtémoc, Ciudad de México"
        assert sample_listing.precio_numerico == 185000

    def test_nuevo_listing_has_null_ubicacion(self, nuevo_listing):
        """VPP / OEM listings legitimately have no location — this is expected."""
        assert nuevo_listing.ubicacion is None
        assert nuevo_listing.condicion == "Nuevo"

    def test_empty_attributes_list(self):
        listing = CarListing(title="Test", raw_attributes=[])
        assert listing.raw_attributes == []

    def test_whitespace_stripped_from_title(self):
        listing = CarListing(title="  Nissan Versa  ")
        assert listing.title == "Nissan Versa"


# ═══════════════════════════════════════════════════════════════════════════════
# ② Price Parser Tests
# ═══════════════════════════════════════════════════════════════════════════════

class TestPriceParser:
    @pytest.mark.parametrize("raw, expected", [
        # Standard MX format (comma = thousands separator)
        ("$ 185,000",      185000.0),
        ("350,000",        350000.0),
        ("1,200,000",      1200000.0),
        ("85000",          85000.0),
        ("$85,500.50",     85500.50),
        # Without currency symbol (seen in sample_cars.json record 3)
        ("842,900",        842900.0),
        # Clean int (from aria-label path)
        ("625900",         625900.0),
        # Edge cases
        ("",               None),
        (None,             None),
        ("consultar",      None),
        ("precio a tratar", None),
    ])
    def test_parse_price(self, raw, expected):
        result = _parse_price(raw)
        assert result == expected

    def test_price_without_dollar_sign(self):
        """Card 3 in sample data had no $ prefix — must still parse."""
        assert _parse_price("842,900") == 842900.0


# ═══════════════════════════════════════════════════════════════════════════════
# ③ Year Parser Tests
# ═══════════════════════════════════════════════════════════════════════════════

class TestYearParser:
    @pytest.mark.parametrize("attrs, title, expected", [
        (["2019", "45,000 km"],    "VW Jetta 2019",   2019),
        (["45,000 km", "Gasolina"], "Jetta 2018",      2018),
        (["Automático"],            "Tsuru",            None),
        (["2024"],                  None,               2024),
        ([],                        "Autos 1985",       1985),
        (["2026"],                  None,               2026),   # new-car case
    ])
    def test_parse_year(self, attrs, title, expected):
        assert _parse_year(attrs, title) == expected


# ═══════════════════════════════════════════════════════════════════════════════
# ④ Kilometres Parser Tests
# ═══════════════════════════════════════════════════════════════════════════════

class TestKmParser:
    @pytest.mark.parametrize("attrs, expected", [
        (["45,000 km"],           45000.0),
        (["120000km"],            120000.0),
        (["8.500 kms"],           8500.0),
        (["35000 kilómetros"],    35000.0),
        (["Gasolina", "2020"],    None),
        ([],                      None),
        (["0 Km"],                0.0),     # new-car "0 Km" must parse to 0.0, not None
    ])
    def test_parse_km(self, attrs, expected):
        assert _parse_kilometres(attrs) == expected


# ═══════════════════════════════════════════════════════════════════════════════
# ⑤ Geo Normalisation Tests
# ═══════════════════════════════════════════════════════════════════════════════

class TestGeoNormalisation:
    @pytest.mark.parametrize("raw, expected_contains", [
        ("CDMX",                              "Ciudad de México"),
        ("Cuauhtémoc, Ciudad de México",       "Ciudad de México"),
        ("Benito Juárez - Distrito Federal",   "Ciudad de México"),  # from live sample
        ("Guadalajara, Jalisco",               "Jalisco"),
        ("Monterrey",                          "Nuevo León"),
        ("Tijuana",                            "Baja California"),
        (None,                                 None),
    ])
    def test_normalise_geo(self, raw, expected_contains):
        result = _normalise_geo(raw)
        if expected_contains is None:
            assert result is None
        else:
            assert expected_contains in (result or "")

    def test_null_ubicacion_passes_through(self):
        """None ubicacion must not raise — silver layer must tolerate it."""
        assert _normalise_geo(None) is None


# ═══════════════════════════════════════════════════════════════════════════════
# ⑥ Condition Classifier Tests  (new)
# ═══════════════════════════════════════════════════════════════════════════════

class TestCondicionClassifier:
    @pytest.mark.parametrize("highlight, attrs, expected", [
        ("TIENDA OFICIAL 0 KM",  ["2026", "0 Km"],       "Nuevo"),
        ("0 KM",                  ["2026", "0 Km"],       "Nuevo"),
        ("NUEVO",                 [],                      "Nuevo"),
        ("USADO CERTIFICADO",     ["2019", "45,000 km"],  "Usado"),
        ("SEMINUEVO",             ["2022", "12,000 km"],  "Usado"),
        (None,                    ["2020", "0 Km"],       "Nuevo"),   # badge absent → infer from km
        (None,                    ["2019", "45,000 km"],  "Usado"),   # badge absent → infer from km
        (None,                    ["Gasolina"],            None),      # not enough info
        (None,                    [],                      None),
    ])
    def test_classify_condicion(self, highlight, attrs, expected):
        assert _classify_condicion(highlight, attrs) == expected


# ═══════════════════════════════════════════════════════════════════════════════
# ⑦ Marca / Modelo Parser Tests  (new)
# ═══════════════════════════════════════════════════════════════════════════════

class TestMarcaModeloParser:
    @pytest.mark.parametrize("seller, title, exp_marca, exp_modelo", [
        # VPP listing — seller present
        ("Nissan Tienda oficial", "Nissan Urvan 2.5 Panel Mt",     "Nissan",     "Urvan"),
        ("Kia",                   "Kia Seltos 1.5 Sx At",          "Kia",        "Seltos"),
        # Private listing — no seller, fall back to title
        (None,                    "Volkswagen Jetta 2019 Trendline","Volkswagen", "Jetta"),
        (None,                    "Honda Civic Si 2022",            "Honda",      "Civic"),
        # Edge: seller has verification badge text leaked in
        ("BMW Verificado",        "BMW Serie 3 330i",               "Bmw",        "Serie"),
        # No info at all
        (None,                    None,                             None,          None),
    ])
    def test_parse_marca_modelo(self, seller, title, exp_marca, exp_modelo):
        marca, modelo = _parse_marca_modelo(seller, title)
        assert marca == exp_marca
        assert modelo == exp_modelo


# ═══════════════════════════════════════════════════════════════════════════════
# ⑧ Año Extractor Tests  (new)
# ═══════════════════════════════════════════════════════════════════════════════

class TestAñoExtractor:
    @pytest.mark.parametrize("attrs, expected", [
        (["2026", "0 Km"],          "2026"),
        (["2019", "45,000 km"],     "2019"),
        (["Gasolina", "Automático"], None),
        ([],                         None),
        (["0 Km", "2025"],           "2025"),   # year not first — still found
    ])
    def test_extract_año_raw(self, attrs, expected):
        assert _extract_año_raw(attrs) == expected


# ═══════════════════════════════════════════════════════════════════════════════
# ⑨ Attribute Classifier Tests
# ═══════════════════════════════════════════════════════════════════════════════

class TestAttributeClassifiers:
    @pytest.mark.parametrize("attrs, expected", [
        (["Gasolina"],      "Gasolina"),
        (["Diesel"],        "Diésel"),
        (["Eléctrico"],     "Eléctrico"),
        (["Híbrido"],       "Híbrido"),
        (["2020", "45km"],  None),
    ])
    def test_fuel_type(self, attrs, expected):
        assert _extract_fuel_type(attrs) == expected

    @pytest.mark.parametrize("attrs, expected", [
        (["Automático"],    "Automático"),
        (["manual"],        "Manual"),
        (["CVT"],           "CVT"),
        (["2020", "45km"],  None),
    ])
    def test_transmission(self, attrs, expected):
        assert _extract_transmission(attrs) == expected


# ═══════════════════════════════════════════════════════════════════════════════
# ⑩ ETL Pipeline Integration Tests
# ═══════════════════════════════════════════════════════════════════════════════

class TestETLPipeline:

    def test_save_bronze_creates_file(self, tmp_path, sample_listing, monkeypatch):
        monkeypatch.setattr("src.transformers.clean_data.BRONZE_DIR", tmp_path)
        path = save_bronze([sample_listing], run_id="test_run")
        assert path.exists()
        lines = [l for l in path.read_text().splitlines() if l.strip()]
        assert len(lines) == 1

    def test_save_bronze_idempotent(self, tmp_path, sample_listing, monkeypatch):
        """Saving the same listing_id twice must NOT produce duplicate rows."""
        monkeypatch.setattr("src.transformers.clean_data.BRONZE_DIR", tmp_path)
        save_bronze([sample_listing], run_id="test_idem")
        save_bronze([sample_listing], run_id="test_idem")
        path = tmp_path / "raw_test_idem.jsonl"
        lines = [l for l in path.read_text().splitlines() if l.strip()]
        assert len(lines) == 1

    def test_transform_produces_parquet(self, tmp_path, bronze_jsonl, monkeypatch):
        monkeypatch.setattr("src.transformers.clean_data.SILVER_DIR", tmp_path)
        parquet_path, df = transform_bronze_to_silver(bronze_jsonl, run_id="test_run")
        assert parquet_path.exists()
        assert len(df) == 1

    def test_silver_has_all_expected_columns(self, tmp_path, bronze_jsonl, monkeypatch):
        """Verify silver schema contains all required output columns."""
        monkeypatch.setattr("src.transformers.clean_data.SILVER_DIR", tmp_path)
        _, df = transform_bronze_to_silver(bronze_jsonl, run_id="test_cols")
        required = {"listing_id", "title", "marca", "modelo", "precio",
                    "año", "kilometraje", "condicion", "combustible",
                    "transmision", "ubicacion", "url"}
        missing = required - set(df.columns)
        assert not missing, f"Missing columns in silver output: {missing}"

    def test_transform_parsed_fields(self, tmp_path, bronze_jsonl, monkeypatch):
        """Used-car listing: all numeric fields must parse correctly."""
        monkeypatch.setattr("src.transformers.clean_data.SILVER_DIR", tmp_path)
        _, df = transform_bronze_to_silver(bronze_jsonl, run_id="test_fields")
        row = df.iloc[0]
        assert row["precio"]      == 185000.0,  f"precio={row['precio']}"
        assert row["año"]         == 2019,       f"año={row['año']}"
        assert row["kilometraje"] == 45000.0,    f"km={row['kilometraje']}"
        assert row["marca"]       == "Volkswagen"
        assert row["modelo"]      == "Jetta"
        assert row["condicion"]   == "Usado"
        assert "Ciudad de México" in str(row["ubicacion"]), f"ubicacion={row['ubicacion']}"
        assert row["combustible"] == "Gasolina"
        assert row["transmision"] == "Automático"

    def test_nuevo_listing_null_ubicacion_passes_etl(self, tmp_path, nuevo_listing, monkeypatch):
        """VPP/OEM listings have null ubicacion — ETL must not crash or drop the row."""
        monkeypatch.setattr("src.transformers.clean_data.BRONZE_DIR", tmp_path)
        monkeypatch.setattr("src.transformers.clean_data.SILVER_DIR", tmp_path)
        path = save_bronze([nuevo_listing], run_id="test_nuevo")
        _, df = transform_bronze_to_silver(path, run_id="test_nuevo")
        assert len(df) == 1
        assert df.iloc[0]["ubicacion"] is None or pd.isna(df.iloc[0]["ubicacion"])
        assert df.iloc[0]["condicion"] == "Nuevo"

    def test_mixed_listing_types(self, tmp_path, mixed_bronze_jsonl, monkeypatch):
        """Mix of VPP and regular listings — both must survive the pipeline."""
        monkeypatch.setattr("src.transformers.clean_data.SILVER_DIR", tmp_path)
        _, df = transform_bronze_to_silver(mixed_bronze_jsonl, run_id="test_mixed")
        assert len(df) == 2
        # Used-car row has ubicacion; new-car row does not
        usado_row = df[df["condicion"] == "Usado"].iloc[0]
        nuevo_row  = df[df["condicion"] == "Nuevo"].iloc[0]
        assert pd.notna(usado_row["ubicacion"])
        assert pd.isna(nuevo_row["ubicacion"])

    def test_deduplication_on_listing_id(self, tmp_path, sample_listing, monkeypatch):
        monkeypatch.setattr("src.transformers.clean_data.BRONZE_DIR", tmp_path)
        monkeypatch.setattr("src.transformers.clean_data.SILVER_DIR", tmp_path)
        path = tmp_path / "raw_dedup.jsonl"
        row = json.dumps(sample_listing.model_dump(mode="json"), default=str)
        path.write_text(row + "\n" + row + "\n", encoding="utf-8")
        _, df = transform_bronze_to_silver(path, run_id="dedup")
        assert len(df) == 1

    def test_data_quality_flags_present(self, tmp_path, bronze_jsonl, monkeypatch):
        """Silver output must include all QA boolean flags."""
        monkeypatch.setattr("src.transformers.clean_data.SILVER_DIR", tmp_path)
        _, df = transform_bronze_to_silver(bronze_jsonl, run_id="test_qa")
        for flag in ["tiene_precio", "tiene_año", "tiene_km", "tiene_ubicacion"]:
            assert flag in df.columns, f"Missing QA flag: {flag}"
        # Use == (not 'is') because pandas returns numpy.bool_, not Python bool
        assert df.iloc[0]["tiene_precio"] == True
        assert df.iloc[0]["tiene_año"]    == True
        assert df.iloc[0]["tiene_km"]     == True

    def test_vpp_url_detection(self, tmp_path, nuevo_listing, monkeypatch):
        """VPP URLs contain '/vpp/' — useful for downstream null-ubicacion explanation."""
        monkeypatch.setattr("src.transformers.clean_data.BRONZE_DIR", tmp_path)
        monkeypatch.setattr("src.transformers.clean_data.SILVER_DIR", tmp_path)
        path = save_bronze([nuevo_listing], run_id="test_vpp")
        _, df = transform_bronze_to_silver(path, run_id="test_vpp")
        assert "/vpp/" in df.iloc[0]["url"]
