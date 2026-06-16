"""
dom_inspector.py — One-shot DOM class dumper for a single ML listing card.
Prints all unique class names found inside the first .ui-search-layout__item
so we can identify the correct attribute/location selectors.

Usage:
    python dom_inspector.py
"""
import asyncio
import re
from playwright.async_api import async_playwright
from playwright_stealth import stealth_async

TARGET_URL = "https://autos.mercadolibre.com.mx"

async def inspect():
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=False, slow_mo=80)
        ctx = await browser.new_context(
            locale="es-MX",
            timezone_id="America/Mexico_City",
            user_agent="Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        )
        page = await ctx.new_page()
        await stealth_async(page)
        await page.goto(TARGET_URL, wait_until="domcontentloaded", timeout=30_000)
        await page.wait_for_selector(".ui-search-layout__item", timeout=15_000)

        # Dump the full inner HTML of the FIRST card
        card = page.locator(".ui-search-layout__item").first
        html = await card.inner_html()

        # Extract every class= value
        classes = re.findall(r'class="([^"]+)"', html)
        unique = sorted({c.strip() for line in classes for c in line.split()})

        print("\n=== All classes in first card ===")
        for cls in unique:
            print(f"  .{cls}")

        # Print the raw innerText of the card so we can see what text is present
        print("\n=== Card innerText ===")
        text = await card.inner_text()
        print(text)

        # Also dump full HTML for deep inspection
        from pathlib import Path
        Path("data/bronze/card_html.html").write_text(
            f"<html><body>{html}</body></html>", encoding="utf-8"
        )
        print("\nFull card HTML saved to data/bronze/card_html.html")

        await browser.close()

asyncio.run(inspect())
