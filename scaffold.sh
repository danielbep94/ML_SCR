#!/usr/bin/env bash
# =============================================================================
# scaffold.sh — Project Folder Scaffolding
# Mercado Libre Mexico Vehicle Catalog Scraper
# =============================================================================
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
echo "📁 Scaffolding project at: $PROJECT_ROOT"

# ── Directory tree ────────────────────────────────────────────────────────────
declare -a DIRS=(
    "src/scraper"
    "src/transformers"
    "config"
    "data/bronze"
    "data/silver"
    "tests"
    "logs"
)

for dir in "${DIRS[@]}"; do
    mkdir -p "$PROJECT_ROOT/$dir"
    echo "  ✔ Created $dir/"
done

# ── Python package markers ────────────────────────────────────────────────────
declare -a INITS=(
    "src/__init__.py"
    "src/scraper/__init__.py"
    "src/transformers/__init__.py"
    "tests/__init__.py"
)

for init in "${INITS[@]}"; do
    touch "$PROJECT_ROOT/$init"
    echo "  ✔ Created $init"
done

# ── Placeholder config ────────────────────────────────────────────────────────
cat > "$PROJECT_ROOT/config/settings.yaml" <<'YAML'
scraper:
  base_url: "https://autos.mercadolibre.com.mx"
  headless: true
  max_pages: 200
  concurrency: 1          # keep at 1 to avoid detection
  request_delay_min: 1.5  # seconds
  request_delay_max: 3.5
  max_retries: 3
  viewport:
    width: 1280
    height: 800

proxy:
  enabled: false
  # host: "proxy.example.com"
  # port: 8080
  # username: ""
  # password: ""

paths:
  bronze: "data/bronze"
  silver: "data/silver"
  logs:   "logs"
YAML
echo "  ✔ Created config/settings.yaml"

# ── .gitignore ────────────────────────────────────────────────────────────────
cat > "$PROJECT_ROOT/.gitignore" <<'GITIGNORE'
__pycache__/
*.py[cod]
*.egg-info/
.env
.venv/
venv/
data/bronze/
data/silver/
logs/
.DS_Store
*.jsonl
*.json
!data/.gitkeep
GITIGNORE
touch "$PROJECT_ROOT/data/bronze/.gitkeep"
touch "$PROJECT_ROOT/data/silver/.gitkeep"
echo "  ✔ Created .gitignore"

echo ""
echo "✅ Scaffold complete. Run: pip install -r requirements.txt"
echo "   Then: playwright install chromium"
