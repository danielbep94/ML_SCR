"""
main.py — Production Async Orchestrator
========================================
Entry point for a full production scraping + ETL run.

Usage:
    python main.py [--max-pages N] [--headless] [--run-id LABEL]

Environment Variables:
    PROXY_SERVER    e.g. http://proxy.example.com:8080
    PROXY_USER      proxy username (optional)
    PROXY_PASS      proxy password (optional)
    MAX_PAGES       override max pages to scrape
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from datetime import datetime
from pathlib import Path

from loguru import logger

from src.scraper.browser import BrowserConfig, BrowserManager, ProxyConfig
from src.scraper.extraction import run_pagination_loop
from src.transformers.clean_data import run_etl


# ── Logging setup ─────────────────────────────────────────────────────────────
def configure_logging(run_id: str) -> None:
    log_dir = Path("logs")
    log_dir.mkdir(exist_ok=True)

    logger.remove()  # remove default stderr handler

    logger.add(
        sys.stderr,
        level="INFO",
        format=(
            "<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
            "<level>{level: <8}</level> | "
            "<cyan>{name}</cyan>:<cyan>{line}</cyan> — <level>{message}</level>"
        ),
        colorize=True,
    )

    logger.add(
        log_dir / f"scrape_{run_id}.log",
        level="DEBUG",
        rotation="50 MB",
        retention="14 days",
        encoding="utf-8",
        format="{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {name}:{line} — {message}",
    )


# ── CLI args ──────────────────────────────────────────────────────────────────
def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Mercado Libre MX Vehicle Scraper")
    p.add_argument("--max-pages", type=int, default=int(os.getenv("MAX_PAGES", "200")))
    p.add_argument("--headless", action="store_true", default=True)
    p.add_argument("--run-id", type=str, default=None)
    p.add_argument("--delay-min", type=float, default=1.5)
    p.add_argument("--delay-max", type=float, default=3.5)
    return p.parse_args()


# ── Proxy config from env ─────────────────────────────────────────────────────
def build_proxy() -> ProxyConfig | None:
    server = os.getenv("PROXY_SERVER")
    if not server:
        return None
    return ProxyConfig(
        server=server,
        username=os.getenv("PROXY_USER"),
        password=os.getenv("PROXY_PASS"),
    )


# ── Core async run ────────────────────────────────────────────────────────────
async def run(args: argparse.Namespace, run_id: str) -> None:
    configure_logging(run_id)
    logger.info("=== Mercado Libre MX Scraper | run_id={} ===", run_id)

    browser_cfg = BrowserConfig(
        headless=args.headless,
        proxy=build_proxy(),
    )

    async with BrowserManager(browser_cfg) as manager:
        page = await manager.new_page()

        listings = await run_pagination_loop(
            page=page,
            # ✅ Correct paginated catalog URL — supports _Desde_ offset pagination
            # ❌ DO NOT use "https://autos.mercadolibre.com.mx" — that's a showcase
            #    landing page with no pagination (returns same 48 cards every page)
            base_url="https://autos.mercadolibre.com.mx/autos",
            max_pages=args.max_pages,
            delay_min=args.delay_min,
            delay_max=args.delay_max,
        )

    logger.info("Scraping complete | {} raw listings → running ETL …", len(listings))
    silver_df, master_df = run_etl(listings, run_id)

    logger.success(
        "Pipeline finished | run={} | this_run={} rows | master_total={} rows",
        run_id, len(silver_df), len(master_df),
    )

    # ── This Run Summary ───────────────────────────────────────────────────────
    if silver_df.empty:
        logger.warning("DataFrame is empty — nothing to summarise.")
        return

    logger.info("── This Run ({}) ──────────────────────────────────────────", run_id)

    if "precio" in silver_df.columns:
        p = silver_df["precio"].dropna()
        logger.info(
            "  💰 Precio MXN | min={:,.0f} | median={:,.0f} | max={:,.0f} | fill={:.0%}",
            p.min(), p.median(), p.max(), silver_df["tiene_precio"].mean(),
        )

    if "año" in silver_df.columns:
        y = silver_df["año"].dropna()
        mode_val = int(y.mode().iloc[0]) if not y.mode().empty else "N/A"
        logger.info(
            "  📅 Año       | min={} | max={} | more_common={} | fill={:.0%}",
            int(y.min()), int(y.max()), mode_val, silver_df["tiene_año"].mean(),
        )

    if "condicion" in silver_df.columns:
        cond = silver_df["condicion"].value_counts(dropna=False)
        cond_str = " | ".join(f"{k}={v}" for k, v in cond.items())
        logger.info("  🏷️  Condicion | {}", cond_str)

    if "ubicacion" in silver_df.columns:
        fill = silver_df["tiene_ubicacion"].mean()
        top = silver_df["ubicacion"].value_counts().head(3)
        top_str = " | ".join(f"{k}={v}" for k, v in top.items())
        logger.info("  📍 Ubicacion | fill={:.0%} | top={}", fill, top_str)

    if "url" in silver_df.columns:
        vpp     = silver_df["url"].str.contains("/vpp/", na=False).sum()
        regular = len(silver_df) - vpp
        logger.info(
            "  🏪 Card types | VPP/OEM={} ({:.0%}) | Regular/Usado={} ({:.0%})",
            vpp, vpp / len(silver_df), regular, regular / len(silver_df),
        )

    if "marca" in silver_df.columns:
        top_marcas = silver_df["marca"].value_counts().head(5)
        marcas_str = " | ".join(f"{k}={v}" for k, v in top_marcas.items())
        logger.info("  🚗 Top marcas | {}", marcas_str)

    # ── Master Catalog Summary ─────────────────────────────────────────────────
    logger.info("── Master Catalog (all runs) ───────────────────────────────")
    unique_listings = master_df["listing_id"].nunique()
    runs_done       = master_df["run_date"].nunique() if "run_date" in master_df.columns else "?"
    first_run       = master_df["run_date"].min()     if "run_date" in master_df.columns else "?"
    last_run        = master_df["run_date"].max()     if "run_date" in master_df.columns else "?"

    # New listings this run (IDs not seen before today)
    if "first_seen" in master_df.columns and "run_date" in master_df.columns:
        run_date_val = silver_df["run_date"].iloc[0]
        new_today = (master_df["first_seen"].dt.date == run_date_val).sum() \
                    if hasattr(master_df["first_seen"].iloc[0], 'date') \
                    else (master_df["first_seen"] == run_date_val).sum()
    else:
        new_today = len(silver_df)

    logger.info("  📦 Total unique listings : {:,}", unique_listings)
    logger.info("  🆕 New this run          : {:,}", new_today)
    logger.info("  📅 Runs recorded         : {}", runs_done)
    logger.info("  📆 Date range            : {} → {}", first_run, last_run)

    from pathlib import Path as _Path
    master_path = _Path("data/silver/master_catalog.parquet")
    if master_path.exists():
        size_kb = master_path.stat().st_size / 1024
        logger.info("  💾 Master file size      : {:.0f} KB  ({})", size_kb, master_path.name)

    # ── Quality Gates ──────────────────────────────────────────────────────────
    THRESHOLDS = {
        "tiene_precio":    (0.90, "precio"),
        "tiene_año":       (0.85, "año"),
        "tiene_km":        (0.70, "kilometraje"),
        "tiene_ubicacion": (0.40, "ubicacion"),
    }
    logger.info("── Quality Gates ───────────────────────────────────────────")
    all_ok = True
    for flag, (threshold, col) in THRESHOLDS.items():
        rate = silver_df[flag].mean() if flag in silver_df.columns else 0.0
        status = "✅" if rate >= threshold else "⚠️ "
        logger.info("  {} {:<18} fill={:.0%}  (threshold {:.0%})",
                    status, col, rate, threshold)
        if rate < threshold:
            all_ok = False
    if all_ok:
        logger.success("  All quality gates passed.")
    else:
        logger.warning("  Some quality gates failed — review the fields above.")


if __name__ == "__main__":
    args = parse_args()
    run_id = args.run_id or datetime.now().strftime("%Y%m%d_%H%M%S")
    asyncio.run(run(args, run_id))
