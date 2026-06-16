"""
src/scraper/extraction.py — Pagination & Extraction Engine
==========================================================
Responsibilities:
  • Pydantic schema for raw car listing validation
  • Per-card data extraction with graceful fallback on DOM variation
  • Jittered delay helpers to mimic human browsing cadence
  • Deterministic pagination loop targeting Mercado Libre's "Siguiente" button
"""

from __future__ import annotations

import asyncio
import random
import re
from datetime import datetime, timezone
from typing import Optional

from playwright.async_api import Page, TimeoutError as PlaywrightTimeout
from pydantic import BaseModel, Field, field_validator, model_validator
from loguru import logger


# ═══════════════════════════════════════════════════════════════════════════════
# ① Pydantic Validation Schema
# ═══════════════════════════════════════════════════════════════════════════════

class CarListing(BaseModel):
    """
    Raw (bronze-layer) car listing as extracted from the DOM.
    All string fields are validated but kept unmodified — cleaning happens
    in the silver-layer transformer.
    """

    model_config = {"str_strip_whitespace": True, "extra": "ignore"}

    # ── Identity ──────────────────────────────────────────────────────────────
    listing_id: Optional[str] = Field(
        None,
        description="Mercado Libre listing ID, e.g. 'MLM1234567890'",
        pattern=r"^MLM\d+$",
    )
    url: Optional[str] = Field(None, description="Canonical listing URL (no query params)")

    # ── Descriptive ───────────────────────────────────────────────────────────
    title: Optional[str] = Field(None, max_length=512)
    price_raw: Optional[str] = Field(
        None, description="Price string as displayed, e.g. '$ 625,900'"
    )
    precio_numerico: Optional[int] = Field(
        None, description="Clean integer price from aria-label, e.g. 625900"
    )
    image_url: Optional[str] = None

    # ── Vehicle-specific enriched fields ──────────────────────────────────────
    marca: Optional[str] = Field(
        None,
        description="Brand/make, e.g. 'Nissan'. Extracted from .poly-component__seller.",
    )
    modelo: Optional[str] = Field(
        None,
        description="Model name, e.g. 'Urvan'. Parsed from title after brand.",
    )
    año_raw: Optional[str] = Field(
        None,
        description="Manufacturing year as raw string, e.g. '2026'.",
    )
    condicion: Optional[str] = Field(
        None,
        description="'Nuevo' or 'Usado'. Derived from .poly-component__highlight.",
    )
    ubicacion: Optional[str] = Field(
        None,
        description="Geographic location string, e.g. 'Ciudad de México'.",
    )

    # ── Attributes ────────────────────────────────────────────────────────────
    raw_attributes: list[str] = Field(
        default_factory=list,
        description="Unstructured attribute strings, e.g. ['2026', '0 Km', 'Gasolina']",
    )

    # ── Metadata ──────────────────────────────────────────────────────────────
    page_number: int = Field(1, ge=1)
    scraped_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    # ── Validators ────────────────────────────────────────────────────────────
    @field_validator("url", mode="before")
    @classmethod
    def strip_tracking_params(cls, v: Optional[str]) -> Optional[str]:
        """Remove all query-string and fragment tracking junk from URLs.

        Mercado Libre uses BOTH '?' and '#' as tracking delimiters, e.g.:
          https://…/MLM-123_JM#polycard_client=search-desktop&tracking_id=…
        Strip whichever comes first.
        """
        if not v:
            return v
        # Strip fragment first (#), then query string (?)
        v = v.split("#")[0]
        v = v.split("?")[0]
        return v.strip() or None

    @model_validator(mode="after")
    def derive_listing_id_from_url(self) -> "CarListing":
        """Auto-populate listing_id from url if not already set."""
        if not self.listing_id and self.url:
            match = re.search(r"MLM-?(\d+)", self.url, re.IGNORECASE)
            if match:
                self.listing_id = f"MLM{match.group(1)}"
        return self


# ═══════════════════════════════════════════════════════════════════════════════
# ② Delay Utilities
# ═══════════════════════════════════════════════════════════════════════════════

async def human_delay(
    min_s: float = 1.5,
    max_s: float = 3.5,
) -> None:
    """
    Jittered async sleep that mimics human reading/reaction time.
    Uses a beta distribution skewed towards the lower bound so the scraper
    feels fast but still unpredictable.
    """
    # Beta(2, 5) peaks around 28% of range → biased towards min_s
    beta_sample = random.betavariate(2, 5)
    delay = min_s + beta_sample * (max_s - min_s)
    logger.trace("Sleeping {:.2f}s …", delay)
    await asyncio.sleep(delay)


async def micro_delay(min_ms: int = 200, max_ms: int = 800) -> None:
    """Sub-second micro-delay for between-card interactions."""
    await asyncio.sleep(random.randint(min_ms, max_ms) / 1000)


# ═══════════════════════════════════════════════════════════════════════════════
# ③ Card Selectors (tried in priority order)
# ═══════════════════════════════════════════════════════════════════════════════

# Mercado Libre periodically renames CSS classes — we try multiple candidates.
SELECTORS = {
    "card": [
        ".ui-search-layout__item",
        ".poly-card",
        "[data-testid='polycards-grid-item']",
    ],
    "title": [
        "h2.ui-search-item__title",
        ".poly-component__title",
        "h2[class*='title']",
        "a[class*='title']",
    ],
    "price": [
        # Live DOM (2026-06): ML poly-card uses andes-money-amount components
        ".andes-money-amount__fraction",
        ".poly-price__current .andes-money-amount__fraction",
        ".poly-component__price .andes-money-amount__fraction",
        # Legacy / fallback selectors
        ".price-tag-fraction",
        ".poly-price__current .price-tag-fraction",
        "[class*='price-tag-fraction']",
        ".poly-price__current",
    ],
    "link": [
        "a.poly-component__anchor",
        "a[href*='MLM']",
        ".ui-search-item__group--title a",
    ],
    "attrs": [
        # Live DOM (2026-06): ML uses underscore separator, NOT hyphen
        ".poly-attributes_list__item",          # ← correct (underscore)
        ".poly-component__attributes-list .poly-attributes_list__item",
        # Legacy / alternate spellings
        ".poly-attributes-list__item",          # ← old (hyphen) kept as fallback
        ".ui-search-card-attributes__attribute",
        "[class*='attributes_list'] li",
        "[class*='attributes_list'] span",
    ],
    # ── Location: card-level (city/state shown in search results) ───────────
    # NOTE: ML automotive cards often omit location at the card level.
    # The selector list targets both the legacy and poly-card structures.
    "location": [
        ".poly-component__location",
        ".ui-search-item__location",
        ".poly-card--MOT .poly-component__location",
    ],
    # ── Seller / Brand label (e.g. 'Nissan') ─────────────────────────────────
    "seller": [
        ".poly-component__seller",
        ".ui-search-official-store-label",
    ],
    # ── Condition badge (e.g. 'TIENDA OFICIAL 0 KM') ─────────────────────────
    "highlight": [
        ".poly-component__highlight",
        ".ui-search-item__highlight-label",
        "[class*='highlight']",
    ],
    # ── Price — aria-label carries a clean integer, e.g. '625900 pesos...' ───
    "price_aria": [
        ".andes-money-amount[aria-label]",
        ".poly-price__current .andes-money-amount",
        ".poly-component__price .andes-money-amount",
    ],
    "image": [
        "img.poly-component__picture",
        "img.ui-search-result-image__element",
        "img[data-src]",
        ".ui-search-result-image img",
    ],
    "next_btn": [
        ".andes-pagination__button--next a",
        "a[title='Siguiente']",
        "[aria-label='Siguiente']",
        ".ui-search-pagination a[rel='next']",
    ],
    "next_disabled": [
        ".andes-pagination__button--next.andes-pagination__button--disabled",
        ".andes-pagination__button--next[disabled]",
        "li.andes-pagination__button--next.andes-pagination__button--disabled",
    ],
}


# ═══════════════════════════════════════════════════════════════════════════════
# ④ Card Extractor
# ═══════════════════════════════════════════════════════════════════════════════

async def _try_text(card, selectors: list[str], timeout: int = 3000) -> Optional[str]:
    """Try each selector in turn; return first non-empty text found.

    inner_text() can return strings with embedded newlines when a value spans
    multiple DOM spans (e.g. "$\n625,900"). We normalise to a single space.
    """
    for sel in selectors:
        try:
            el = card.locator(sel).first
            if await el.count() == 0:
                continue
            raw = await el.inner_text(timeout=timeout)
            text = " ".join(raw.split())   # collapse \n, \t, multi-space
            if text:
                return text
        except Exception:
            continue
    return None


async def _try_attr(card, selectors: list[str], attr: str, timeout: int = 3000) -> Optional[str]:
    """Try each selector; return first non-empty attribute value found."""
    for sel in selectors:
        try:
            el = card.locator(sel).first
            if await el.count() == 0:
                continue
            value = await el.get_attribute(attr, timeout=timeout)
            if value:
                return value
        except Exception:
            continue
    return None


# ── Condition classifier ──────────────────────────────────────────────────────
def _classify_condicion(highlight_text: Optional[str], attrs: list[str]) -> Optional[str]:
    """
    Derive 'Nuevo' or 'Usado' from the highlight badge text or km attribute.

    Rules (in priority order):
      1. Highlight contains '0 KM' or 'NUEVO'   → 'Nuevo'
      2. Highlight contains 'USADO'              → 'Usado'
      3. First km attribute is '0 Km' / '0 KM'  → 'Nuevo'
      4. Any km attribute is present (>0)        → 'Usado'
    """
    if highlight_text:
        upper = highlight_text.upper()
        # Check Usado variants FIRST — 'NUEVO' is a substring of 'SEMINUEVO'
        if "USADO" in upper or "SEMINUEVO" in upper:
            return "Usado"
        if "0 KM" in upper or "0KM" in upper or re.search(r"\bNUEVO\b", upper):
            return "Nuevo"

    for attr in attrs:
        a = attr.strip().upper()
        if a in ("0 KM", "0KM", "0 KMS"):
            return "Nuevo"
        if re.search(r"\d[\d,.]+\s*KM", a):
            return "Usado"

    return None


# ── Brand/model parser ────────────────────────────────────────────────────────
def _parse_marca_modelo(
    seller_text: Optional[str],
    title: Optional[str],
) -> tuple[Optional[str], Optional[str]]:
    """
    Extract (marca, modelo) from the seller label and/or title.

    Strategy:
      • marca  → cleaned text of .poly-component__seller (strip SVG aria text)
      • modelo → second token in title once marca is removed

    Example:
      VPP card   seller='Nissan Tienda oficial'  title='Nissan Urvan …'  → Nissan/Urvan
      Used card  seller='Grupo'                 title='Buick Encore …'  → Buick/Encore
    """
    # ── Known OEM brands (ML VPP cards show OEM in seller; used-car cards show dealer) ──
    KNOWN_BRANDS: frozenset[str] = frozenset({
        "acura", "alfa", "audi", "bmw", "buick", "cadillac", "chevrolet",
        "chrysler", "citroen", "dodge", "fiat", "ford", "gac", "genesis",
        "geely", "gmc", "honda", "hyundai", "infiniti", "jaguar", "jeep",
        "kia", "land", "lexus", "lincoln", "mazda", "mercedes", "mercedes-benz",
        "mini", "mitsubishi", "nissan", "peugeot", "porsche", "ram", "renault",
        "seat", "skoda", "subaru", "suzuki", "tesla", "toyota", "volkswagen",
        "volvo", "byd", "chery", "haval", "mg", "jac", "foton",
    })

    marca: Optional[str] = None
    modelo: Optional[str] = None

    # ── Try seller span — only trust if first word is a recognised OEM brand ──
    if seller_text:
        cleaned = re.sub(
            r"tienda\s+oficial|verificado", "", seller_text, flags=re.IGNORECASE
        ).strip()
        first_word = cleaned.split()[0].strip().lower() if cleaned else ""
        if first_word in KNOWN_BRANDS:
            marca = first_word.title()

    # ── Fallback: parse brand from title (reliable for ALL card types) ────────
    if not marca and title:
        candidate = title.split()[0].strip().title()
        # Only accept if it looks like a brand word (alphabetic, ≥ 2 chars)
        if candidate.replace("-", "").isalpha() and len(candidate) >= 2:
            marca = candidate

    # ── Modelo: the token in title immediately after the brand ────────────────
    if title and marca:
        title_tokens = title.split()
        marca_lower = marca.lower()
        idx = 0
        for i, tok in enumerate(title_tokens):
            if tok.lower() == marca_lower:
                idx = i + 1
                break
        if idx < len(title_tokens):
            modelo = title_tokens[idx].strip().title()

    return marca, modelo


# ── Year extractor from raw_attributes ───────────────────────────────────────
def _extract_año_raw(attrs: list[str]) -> Optional[str]:
    """Return the first 4-digit year string found in the attributes list."""
    for attr in attrs:
        match = re.search(r"\b(19[5-9]\d|20[0-2]\d)\b", attr)
        if match:
            return match.group(1)
    return None


async def extract_card(card, page_number: int = 1) -> Optional[CarListing]:
    """
    Extract a CarListing from a single DOM card element.
    Returns None if the card yields no usable data (e.g. ad / banner).

    Fields extracted:
      title, price_raw, precio_numerico, url, listing_id,
      marca, modelo, año_raw, condicion, ubicacion,
      raw_attributes, image_url
    """
    await micro_delay(50, 150)  # tiny wait to avoid hammering the renderer

    title     = await _try_text(card, SELECTORS["title"])
    price_raw = await _try_text(card, SELECTORS["price"])

    # ── precio_numerico — read from aria-label (e.g. '625900 pesos mexicanos') ─
    precio_numerico: Optional[int] = None
    for sel in SELECTORS["price_aria"]:
        try:
            el = card.locator(sel).first
            if await el.count() == 0:
                continue
            aria = await el.get_attribute("aria-label", timeout=2000)
            if aria:
                # '625900 pesos mexicanos' → 625900
                digits = re.search(r"([\d,\.]+)", aria)
                if digits:
                    raw_num = digits.group(1).replace(",", "").replace(".", "")
                    precio_numerico = int(raw_num)
                break
        except Exception:
            continue

    # ── URL ───────────────────────────────────────────────────────────────────
    url: Optional[str] = None
    for sel in SELECTORS["link"]:
        try:
            el = card.locator(sel).first
            if await el.count() == 0:
                continue
            href = await el.get_attribute("href", timeout=3000)
            if href:
                url = href.split("#")[0].split("?")[0].strip()
                break
        except Exception:
            continue

    # Skip cards with neither title nor URL (banners / ads)
    if not title and not url:
        logger.debug("Skipping card — no title or URL found.")
        return None

    # ── Raw attributes (year, km, fuel, etc.) ─────────────────────────────────
    raw_attributes: list[str] = []
    for sel in SELECTORS["attrs"]:
        try:
            els = card.locator(sel)
            count = await els.count()
            if count == 0:
                continue
            for i in range(count):
                text = (await els.nth(i).inner_text(timeout=2000)).strip()
                if text:
                    raw_attributes.append(text)
            if raw_attributes:
                break
        except Exception:
            continue

    # ── Ubicacion ─────────────────────────────────────────────────────────────
    ubicacion = await _try_text(card, SELECTORS["location"])

    # ── Seller / Marca raw text ───────────────────────────────────────────────
    seller_text = await _try_text(card, SELECTORS["seller"])

    # ── Condition badge ───────────────────────────────────────────────────────
    highlight_text = await _try_text(card, SELECTORS["highlight"])

    # ── Image ─────────────────────────────────────────────────────────────────
    image_url = (
        await _try_attr(card, SELECTORS["image"], "data-src")
        or await _try_attr(card, SELECTORS["image"], "src")
    )

    # ── Derived fields ────────────────────────────────────────────────────────
    marca, modelo = _parse_marca_modelo(seller_text, title)
    año_raw       = _extract_año_raw(raw_attributes)
    condicion     = _classify_condicion(highlight_text, raw_attributes)

    try:
        listing = CarListing(
            title=title,
            price_raw=price_raw,
            precio_numerico=precio_numerico,
            url=url,
            ubicacion=ubicacion,
            marca=marca,
            modelo=modelo,
            año_raw=año_raw,
            condicion=condicion,
            image_url=image_url,
            raw_attributes=raw_attributes,
            page_number=page_number,
        )
        return listing
    except Exception as exc:
        logger.warning("Pydantic validation error for card: {} — skipping", exc)
        return None


# ═══════════════════════════════════════════════════════════════════════════════
# ⑤ Page Extractor
# ═══════════════════════════════════════════════════════════════════════════════

async def extract_page_listings(page: Page, page_number: int = 1) -> list[CarListing]:
    """
    Extract ALL valid listings from the currently loaded page.
    Tolerates partial DOM failures by processing cards independently.
    """
    listings: list[CarListing] = []

    # Try each card container selector
    for card_sel in SELECTORS["card"]:
        cards = page.locator(card_sel)
        count = await cards.count()
        if count == 0:
            continue

        logger.info("Page {} | {} cards found via selector '{}'", page_number, count, card_sel)

        for i in range(count):
            try:
                listing = await extract_card(cards.nth(i), page_number)
                if listing:
                    listings.append(listing)
            except Exception as exc:
                logger.warning("Card {}/{} on page {} raised: {}", i + 1, count, page_number, exc)

        break  # use first selector that matched

    logger.info("Page {} | {} valid listings extracted.", page_number, len(listings))
    return listings


# ═══════════════════════════════════════════════════════════════════════════════
# ⑥ Pagination Engine
# ═══════════════════════════════════════════════════════════════════════════════

async def has_next_page(page: Page) -> bool:
    """
    Return True if a clickable 'Siguiente' (Next) button exists and is
    NOT in a disabled state.
    """
    # Check disabled state first
    for disabled_sel in SELECTORS["next_disabled"]:
        try:
            disabled_el = page.locator(disabled_sel)
            if await disabled_el.count() > 0:
                logger.debug("Pagination: next button is disabled — last page reached.")
                return False
        except Exception:
            pass

    # Check for active next button
    for next_sel in SELECTORS["next_btn"]:
        try:
            next_el = page.locator(next_sel)
            if await next_el.count() > 0:
                return True
        except Exception:
            pass

    logger.debug("Pagination: no 'Siguiente' element found — assuming last page.")
    return False


async def navigate_to_next_page(
    page: Page,
    timeout: int = 15_000,
) -> bool:
    """
    Click 'Siguiente', wait for navigation, and confirm new content loaded.
    Returns True on success, False on timeout or missing element.
    """
    for next_sel in SELECTORS["next_btn"]:
        try:
            next_el = page.locator(next_sel).first
            if await next_el.count() == 0:
                continue

            async with page.expect_navigation(
                wait_until="domcontentloaded",
                timeout=timeout,
            ):
                await next_el.click()

            # Brief pause so the DOM settles after navigation
            await page.wait_for_timeout(800)
            return True

        except PlaywrightTimeout:
            logger.warning("Timeout waiting for navigation after 'Siguiente' click — retrying selector.")
        except Exception as exc:
            logger.warning("Navigation error: {}", exc)

    return False


async def run_pagination_loop(
    page: Page,
    base_url: str,
    max_pages: int = 200,
    delay_min: float = 1.5,
    delay_max: float = 3.5,
) -> list[CarListing]:
    """
    Full scraping loop using URL-offset pagination (_Desde_N).

    Mercado Libre paginates its catalog via the '_Desde_' query token:
      Page 1: https://autos.mercadolibre.com.mx/autos/_Desde_1
      Page 2: https://autos.mercadolibre.com.mx/autos/_Desde_49
      Page 3: https://autos.mercadolibre.com.mx/autos/_Desde_97
      …

    This is far more reliable than clicking a "Siguiente" button because:
      • The landing page (autos.mercadolibre.com.mx) has no pagination — it's
        a showcase that shows the same 48 promoted cards repeatedly.
      • URL-offset navigation is deterministic and resumable.
      • We stop automatically when a page returns 0 cards (end of catalog).

    Args:
        page:      Active Playwright Page (stealth applied).
        base_url:  Starting URL — MUST be the search/category URL, not the landing page.
        max_pages: Hard cap on pages.
        delay_min/max: Jitter between pages (seconds).

    Returns:
        Flat list of all unique CarListing objects.
    """
    all_listings: list[CarListing] = []
    PAGE_SIZE = 48  # ML shows 48 results per page

    logger.info("Starting pagination loop | max_pages={} | url={}", max_pages, base_url)

    # ── Strip any existing _Desde_ from the base URL so we control it ─────────
    import re as _re
    clean_base = _re.sub(r"/_Desde_\d+", "", base_url.rstrip("/"))

    for current_page in range(1, max_pages + 1):
        offset = (current_page - 1) * PAGE_SIZE + 1   # ML uses 1-indexed offsets
        page_url = f"{clean_base}/_Desde_{offset}" if current_page > 1 else clean_base

        logger.info("── Scraping page {}/{} ──", current_page, max_pages)

        try:
            await page.goto(page_url, wait_until="domcontentloaded", timeout=30_000)
        except PlaywrightTimeout:
            logger.warning("Page {} navigation timed out — stopping.", current_page)
            break

        # Wait for cards (or bail after timeout)
        card_appeared = False
        for card_sel in SELECTORS["card"]:
            try:
                await page.wait_for_selector(card_sel, timeout=12_000)
                card_appeared = True
                break
            except PlaywrightTimeout:
                continue

        if not card_appeared:
            logger.warning("Page {} — no cards appeared after navigation — end of catalog.", current_page)
            break

        # Extract
        page_listings = await extract_page_listings(page, current_page)

        if not page_listings:
            logger.info("Page {} returned 0 listings — end of catalog reached.", current_page)
            break

        all_listings.extend(page_listings)
        logger.info("Page {} | {} valid listings extracted.", current_page, len(page_listings))

        # Stop early if ML served fewer cards than a full page (last page signal)
        if len(page_listings) < PAGE_SIZE * 0.5:  # less than half a page = end
            logger.info("Page {} returned only {} cards (< {}) — likely last page.",
                        current_page, len(page_listings), PAGE_SIZE)
            break

        # Human-like delay before next page
        if current_page < max_pages:
            await human_delay(delay_min, delay_max)

    logger.success(
        "Pagination complete | pages={} | total listings={}",
        min(current_page, max_pages),
        len(all_listings),
    )
    return all_listings
