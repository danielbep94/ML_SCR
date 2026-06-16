# =============================================================================
# Dockerfile — Production Mercado Libre Scraper
# Base: Official Microsoft Playwright Python image (pre-installed browsers)
# =============================================================================

# ── Stage 1: Builder ──────────────────────────────────────────────────────────
FROM mcr.microsoft.com/playwright/python:v1.44.0-jammy AS builder

WORKDIR /app

# Install Python deps into a virtualenv for clean copying
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY requirements.txt .

# Install only production deps (exclude dev/lint tools)
RUN pip install --upgrade pip setuptools wheel && \
    grep -v "^ruff\|^pytest" requirements.txt > requirements_prod.txt && \
    pip install --no-cache-dir -r requirements_prod.txt

# ── Stage 2: Runtime ──────────────────────────────────────────────────────────
FROM mcr.microsoft.com/playwright/python:v1.44.0-jammy AS runtime

LABEL maintainer="data-engineering@yourorg.com" \
      description="Mercado Libre MX Vehicle Catalog Scraper" \
      version="1.0.0"

# ── OS hardening & timezone ───────────────────────────────────────────────────
ENV DEBIAN_FRONTEND=noninteractive \
    TZ=America/Mexico_City \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    PATH="/opt/venv/bin:$PATH"

RUN apt-get update && apt-get install -y --no-install-recommends \
    tzdata \
    ca-certificates \
    && ln -snf /usr/share/zoneinfo/$TZ /etc/localtime \
    && echo $TZ > /etc/timezone \
    && rm -rf /var/lib/apt/lists/*

# ── Non-root user for security ────────────────────────────────────────────────
RUN useradd --create-home --shell /bin/bash scraper
WORKDIR /app

# Copy virtualenv from builder
COPY --from=builder /opt/venv /opt/venv

# ── Install Chromium browser ──────────────────────────────────────────────────
# The base image already includes browser binaries; this ensures they're current.
RUN playwright install chromium --with-deps

# ── Copy application source ───────────────────────────────────────────────────
COPY --chown=scraper:scraper src/       ./src/
COPY --chown=scraper:scraper config/    ./config/
COPY --chown=scraper:scraper main.py    .

# ── Create data directories with correct ownership ────────────────────────────
RUN mkdir -p data/bronze data/silver logs && \
    chown -R scraper:scraper /app

USER scraper

# ── Health check — verifies Python + playwright can import ───────────────────
HEALTHCHECK --interval=30s --timeout=10s --start-period=15s --retries=3 \
    CMD python -c "from playwright.async_api import async_playwright; print('ok')" \
    || exit 1

# ── Volume mount points ───────────────────────────────────────────────────────
VOLUME ["/app/data", "/app/logs"]

# ── Default entrypoint ────────────────────────────────────────────────────────
# Override MAX_PAGES and PROXY_SERVER via environment variables at runtime.
# Example:
#   docker run -e MAX_PAGES=50 -e PROXY_SERVER=http://proxy:8080 \
#              -v $(pwd)/data:/app/data ml-scraper
ENTRYPOINT ["python", "main.py"]
CMD ["--headless", "--max-pages", "200"]
