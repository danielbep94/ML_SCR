"""
local_test.py — Headful DOM Inspector for Mercado Libre Mexico
==============================================================
Runs Playwright in HEADFUL (visible browser) mode to sample the first 5
car listing cards from the main page and saves JSON to data/bronze/sample_cars.json.

Usage:
    python local_test.py

Requirements:
    pip install playwright playwright-stealth
    playwright install chromium
"""

import asyncio
import json
import re
from pathlib import Path
from datetime import datetime, timezone

from playwright.async_api import async_playwright, TimeoutError as PlaywrightTimeout
from playwright_stealth import stealth_async


# ── Constants ─────────────────────────────────────────────────────────────────
TARGET_URL = "https://autos.mercadolibre.com.mx"
OUTPUT_PATH = Path("data/bronze/sample_cars.json")
CARD_SELECTOR = ".ui-search-layout__item"
SAMPLE_SIZE = 5


# ── Helpers ───────────────────────────────────────────────────────────────────
def extract_listing_id(url: str) -> str | None:
    """Pull the MLC/MLM listing ID from a product URL via regex."""
    match = re.search(r"MLM-?(\d+)", url, re.IGNORECASE)
    return f"MLM{match.group(1)}" if match else None


async def extract_card_data(card) -> dict:
    """
    Safely extract structured data from a single listing card element.
    All field access is wrapped in try/except to tolerate DOM variation.
    """
    data: dict = {
        "scraped_at": datetime.now(timezone.utc).isoformat(),
        "listing_id":    None,
        "title":         None,
        "marca":         None,
        "modelo":        None,
        "año":          None,
        "condicion":     None,
        "price_raw":     None,
        "precio_numerico": None,
        "url":           None,
        "ubicacion":     None,
        "raw_attributes": [],
        "image_url":     None,
    }

    # ── Title ─────────────────────────────────────────────────────────────
    try:
        title_el = card.locator("h2.ui-search-item__title, .poly-component__title").first
        data["title"] = " ".join((await title_el.inner_text(timeout=3000)).split())
    except Exception:
        pass

    # ── Price ─────────────────────────────────────────────────────────────────
    # Live DOM (2026-06): price is in .andes-money-amount__fraction (NOT .price-tag-fraction)
    try:
        price_el = card.locator(
            ".andes-money-amount__fraction, "
            ".poly-price__current .andes-money-amount__fraction, "
            ".price-tag-fraction, "
            ".poly-price__current"
        ).first
        raw = (await price_el.inner_text(timeout=3000)).strip()
        # Collapse any embedded newlines/spaces from multi-span rendering
        data["price_raw"] = " ".join(raw.split())
    except Exception:
        pass

    # ── URL / Listing ID ─────────────────────────────────────────────────
    try:
        link_el = card.locator("a.poly-component__anchor, a[href*='MLM']").first
        href = await link_el.get_attribute("href", timeout=3000)
        if href:
            # ML uses '#' as tracking delimiter — must strip BOTH # and ?
            href_clean = href.split("#")[0].split("?")[0].strip()
            data["url"] = href_clean
            data["listing_id"] = extract_listing_id(href)
    except Exception:
        pass

    # ── Marca (brand) — from .poly-component__seller ──────────────────────────
    try:
        seller_el = card.locator(".poly-component__seller").first
        raw_seller = " ".join((await seller_el.inner_text(timeout=2000)).split())
        # Strip leaked SVG aria text ('Tienda oficial', 'Verificado')
        cleaned = re.sub(r"tienda\s+oficial|verificado", "", raw_seller, flags=re.IGNORECASE).strip()
        data["marca"] = cleaned.split()[0].title() if cleaned else None
    except Exception:
        pass

    # ── Modelo — second word in title after stripping the brand ───────────────
    try:
        if data["title"] and data["marca"]:
            tokens = data["title"].split()
            marca_lower = data["marca"].lower()
            for i, tok in enumerate(tokens):
                if tok.lower() == marca_lower and i + 1 < len(tokens):
                    data["modelo"] = tokens[i + 1].title()
                    break
    except Exception:
        pass

    # ── Condición — from .poly-component__highlight badge ───────────────────
    try:
        hl_el = card.locator(".poly-component__highlight").first
        hl_text = " ".join((await hl_el.inner_text(timeout=2000)).split()).upper()
        if "0 KM" in hl_text or "0KM" in hl_text or "NUEVO" in hl_text:
            data["condicion"] = "Nuevo"
        elif "USADO" in hl_text or "SEMINUEVO" in hl_text:
            data["condicion"] = "Usado"
    except Exception:
        pass

    # ── Attributes (year, km, fuel type, etc.) ────────────────────────────────
    # Live DOM uses underscore: poly-attributes_list__item (NOT hyphen)
    try:
        attr_els = card.locator(
            ".poly-attributes_list__item, "
            ".poly-component__attributes-list .poly-attributes_list__item, "
            ".poly-attributes-list__item, "
            ".ui-search-card-attributes__attribute"
        )
        count = await attr_els.count()
        attrs = []
        for i in range(count):
            text = " ".join((await attr_els.nth(i).inner_text(timeout=2000)).split())
            if text:
                attrs.append(text)
        data["raw_attributes"] = attrs
        # Derive año from first 4-digit year in attributes
        for a in attrs:
            m = re.search(r"\b(19[5-9]\d|20[0-2]\d)\b", a)
            if m:
                data["año"] = m.group(1)
                break
    except Exception:
        pass

    # ── precio_numerico — from aria-label on .andes-money-amount ──────────────
    try:
        amt_el = card.locator(".andes-money-amount[aria-label]").first
        aria = await amt_el.get_attribute("aria-label", timeout=2000)
        if aria:
            m = re.search(r"([\d,\.]+)", aria)
            if m:
                data["precio_numerico"] = int(m.group(1).replace(",", "").replace(".", ""))
    except Exception:
        pass

    # ── Image URL ─────────────────────────────────────────────────────────────
    try:
        img_el = card.locator("img.poly-component__picture, img.ui-search-result-image__element").first
        src = await img_el.get_attribute("data-src", timeout=2000) or \
              await img_el.get_attribute("src", timeout=2000)
        data["image_url"] = src
    except Exception:
        pass

    # ── Ubicación ─────────────────────────────────────────────────────────────
    try:
        loc_el = card.locator(
            ".poly-component__location, "
            ".ui-search-item__location"
        ).first
        data["ubicacion"] = " ".join((await loc_el.inner_text(timeout=2000)).split())
    except Exception:
        pass

    return data


# ── Main ──────────────────────────────────────────────────────────────────────
async def run_local_test():
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    async with async_playwright() as p:
        print(f"🚀 Launching Chromium (headful) → {TARGET_URL}")

        browser = await p.chromium.launch(
            headless=False,
            slow_mo=120,   # visible pacing — easier to observe
            args=[
                "--disable-blink-features=AutomationControlled",
                "--no-sandbox",
                "--start-maximized",
            ],
        )

        context = await browser.new_context(
            viewport={"width": 1280, "height": 800},
            user_agent=(
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0.0.0 Safari/537.36"
            ),
            locale="es-MX",
            timezone_id="America/Mexico_City",
            extra_http_headers={
                "Accept-Language": "es-MX,es;q=0.9,en;q=0.8",
                "Accept-Encoding": "gzip, deflate, br",
            },
        )

        page = await context.new_page()

        # Apply stealth patches (removes navigator.webdriver, etc.)
        await stealth_async(page)

        # ── Navigate ──────────────────────────────────────────────────────────
        try:
            await page.goto(TARGET_URL, wait_until="domcontentloaded", timeout=30_000)
            print("  ✔ Page loaded")
        except PlaywrightTimeout:
            print("  ✘ Navigation timed out after 30s — check connectivity")
            await browser.close()
            return

        # ── Wait for listing cards ────────────────────────────────────────────
        try:
            await page.wait_for_selector(CARD_SELECTOR, timeout=15_000)
            print(f"  ✔ Listing cards found ({CARD_SELECTOR})")
        except PlaywrightTimeout:
            print("  ✘ No cards found — Mercado Libre may have changed its DOM")
            # Dump page source for debugging
            html_path = Path("data/bronze/debug_page.html")
            html_path.write_text(await page.content(), encoding="utf-8")
            print(f"  ℹ  Page HTML saved to {html_path} for inspection")
            await browser.close()
            return

        # ── Extract first N cards ─────────────────────────────────────────────
        cards = page.locator(CARD_SELECTOR)
        total_cards = await cards.count()
        sample_n = min(SAMPLE_SIZE, total_cards)
        print(f"  ✔ Found {total_cards} cards on page — sampling first {sample_n}")

        results = []
        for i in range(sample_n):
            card = cards.nth(i)
            print(f"  ⟳ Extracting card {i + 1}/{sample_n} …", end=" ")
            data = await extract_card_data(card)
            results.append(data)
            print(f"  → {data.get('title', '[no title]')[:60]}")

        # ── Save ──────────────────────────────────────────────────────────────
        OUTPUT_PATH.write_text(
            json.dumps(results, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        print(f"\n✅ Sample saved → {OUTPUT_PATH}")
        print(f"   Records: {len(results)}")

        # Pretty-print first record for quick sanity check
        if results:
            print("\n── First Record Preview ──────────────────────────────────")
            print(json.dumps(results[0], ensure_ascii=False, indent=2))

        await browser.close()


if __name__ == "__main__":
    asyncio.run(run_local_test())
