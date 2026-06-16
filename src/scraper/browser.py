"""
src/scraper/browser.py — Browser Context Factory
=================================================
Responsible for:
  • Launching async Playwright browser instances
  • Applying playwright-stealth patches
  • Rotating User-Agents per context
  • Configuring optional proxy settings
  • Enforcing stealth headers & browser fingerprint hardening
"""

from __future__ import annotations

import re
import random
from typing import Optional
from dataclasses import dataclass, field

from playwright.async_api import (
    async_playwright,
    Browser,
    BrowserContext,
    Page,
    Playwright,
)
from playwright_stealth import stealth_async
from loguru import logger


# ── User-Agent Pool ───────────────────────────────────────────────────────────
# Rotated per browser context to avoid fingerprinting.
USER_AGENTS: list[str] = [
    # Chrome on macOS (most common desktop UA in MX)
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 13_3_1) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    # Chrome on Windows
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.6261.112 Safari/537.36",
    # Firefox on macOS
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:126.0) Gecko/20100101 Firefox/126.0",
    # Edge on Windows
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36 Edg/124.0.0.0",
]

# ── Viewport sizes — randomised to frustrate canvas fingerprinting ────────────
VIEWPORTS: list[dict] = [
    {"width": 1280, "height": 800},
    {"width": 1366, "height": 768},
    {"width": 1440, "height": 900},
    {"width": 1920, "height": 1080},
    {"width": 1536, "height": 864},
]


# ── Config Dataclass ──────────────────────────────────────────────────────────
@dataclass
class ProxyConfig:
    server: str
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


# ── Browser Manager ───────────────────────────────────────────────────────────
class BrowserManager:
    """
    Context-manager-compatible browser factory.

    Usage:
        async with BrowserManager(config) as manager:
            page = await manager.new_page()
            # … do work …
    """

    def __init__(self, config: BrowserConfig | None = None):
        self.config: BrowserConfig = config or BrowserConfig()
        self._playwright: Playwright | None = None
        self._browser: Browser | None = None

    # ── Lifecycle ─────────────────────────────────────────────────────────────
    async def __aenter__(self) -> "BrowserManager":
        await self.start()
        return self

    async def __aexit__(self, *_) -> None:
        await self.close()

    async def start(self) -> None:
        """Launch Playwright and Chromium."""
        self._playwright = await async_playwright().start()
        launch_args = [
            "--disable-blink-features=AutomationControlled",
            "--disable-dev-shm-usage",
            "--no-sandbox",
            "--disable-setuid-sandbox",
            "--disable-gpu",
            "--disable-features=IsolateOrigins,site-per-process",
            "--lang=es-MX",
        ] + self.config.extra_args

        proxy_settings: dict | None = None
        if self.config.proxy:
            proxy_settings = {"server": self.config.proxy.server}
            if self.config.proxy.username:
                proxy_settings["username"] = self.config.proxy.username
                proxy_settings["password"] = self.config.proxy.password

        self._browser = await self._playwright.chromium.launch(
            headless=self.config.headless,
            slow_mo=self.config.slow_mo,
            args=launch_args,
            proxy=proxy_settings,
        )
        logger.info(
            "Browser launched | headless={} | proxy={}",
            self.config.headless,
            bool(self.config.proxy),
        )

    async def close(self) -> None:
        """Gracefully shut down browser and Playwright handle."""
        if self._browser:
            await self._browser.close()
        if self._playwright:
            await self._playwright.stop()
        logger.info("Browser closed.")

    # ── Context / Page factory ────────────────────────────────────────────────
    async def new_context(self) -> BrowserContext:
        """
        Create a fresh BrowserContext with a randomly selected User-Agent
        and viewport to reduce fingerprint consistency.
        """
        assert self._browser is not None, "Call start() first."

        ua = random.choice(USER_AGENTS)
        vp = random.choice(VIEWPORTS)

        context = await self._browser.new_context(
            user_agent=ua,
            viewport=vp,
            locale=self.config.locale,
            timezone_id=self.config.timezone,
            java_script_enabled=True,
            ignore_https_errors=True,
            extra_http_headers={
                "Accept-Language": "es-MX,es;q=0.9,en-US;q=0.8,en;q=0.7",
                "Accept-Encoding": "gzip, deflate, br",
                "Accept": (
                    "text/html,application/xhtml+xml,application/xml;"
                    "q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8"
                ),
                "Sec-Fetch-Site": "none",
                "Sec-Fetch-Mode": "navigate",
                "Sec-Fetch-User": "?1",
                "Sec-Fetch-Dest": "document",
                "Upgrade-Insecure-Requests": "1",
            },
        )

        # Block image/font/media to dramatically speed up scraping
        await context.route(
            "**/*.{png,jpg,jpeg,gif,webp,svg,ico,woff,woff2,ttf,mp4,mp3}",
            lambda route: route.abort(),
        )
        # Block analytics & ad scripts
        await context.route(
            re.compile(
                r"(google-analytics|doubleclick|facebook\.net|ads\.mercadolibre|"
                r"mercadopago\.com\.mx/px|amplitude|segment\.io|sentry\.io)"
            ),
            lambda route: route.abort(),
        )

        logger.debug("New context | UA={} | viewport={}x{}", ua[:40], vp["width"], vp["height"])
        return context

    async def new_page(self) -> Page:
        """Convenience method: new context + stealthed page."""
        context = await self.new_context()
        page = await context.new_page()
        await stealth_async(page)

        # Override navigator properties often checked by bot detectors
        await page.add_init_script("""
            Object.defineProperty(navigator, 'webdriver', { get: () => undefined });
            Object.defineProperty(navigator, 'plugins', { get: () => [1, 2, 3, 4, 5] });
            Object.defineProperty(navigator, 'languages', { get: () => ['es-MX', 'es', 'en'] });
            window.chrome = { runtime: {} };
        """)

        return page

