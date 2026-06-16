#!/bin/bash
# ============================================================
# run_daily.sh — Mercado Libre MX daily scrape wrapper
# Add to crontab:   0 8 * * * /Users/victordaniel/ML_SCR/run_daily.sh
# ============================================================
set -euo pipefail

PROJ_DIR="/Users/victordaniel/ML_SCR"
LOG_DIR="$PROJ_DIR/logs"
RUN_ID="daily_$(date +%Y%m%d_%H%M)"
MIN_ROWS=500        # alert if fewer records scraped
RETAIN_DAYS=30      # delete files older than this

cd "$PROJ_DIR"
mkdir -p "$LOG_DIR"

echo "[$(date '+%Y-%m-%d %H:%M:%S')] ── Starting run: $RUN_ID ──" | tee -a "$LOG_DIR/cron.log"

# Activate conda
source /opt/miniconda3/etc/profile.d/conda.sh
conda activate base

# Run the scraper
python main.py --max-pages 200 --run-id "$RUN_ID" >> "$LOG_DIR/cron.log" 2>&1
EXIT_CODE=$?

if [ $EXIT_CODE -ne 0 ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] ❌ Scraper exited with code $EXIT_CODE" | tee -a "$LOG_DIR/cron.log"
    exit $EXIT_CODE
fi

# Count records written
ROWS=$(python3 -c "
from pathlib import Path
import glob, json
files = sorted(glob.glob('data/bronze/raw_${RUN_ID}.jsonl'))
if files:
    print(sum(1 for _ in open(files[-1])))
else:
    print(0)
" 2>/dev/null || echo "0")

echo "[$(date '+%Y-%m-%d %H:%M:%S')] ✅ Done: $RUN_ID | rows=$ROWS" | tee -a "$LOG_DIR/cron.log"

# Alert if too few records (possible ML block)
if [ "$ROWS" -lt "$MIN_ROWS" ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] ⚠️  ALERT: Only $ROWS records — possible block or catalog change" | tee -a "$LOG_DIR/cron.log"
fi

# Cleanup old files (keep last RETAIN_DAYS days)
find "$PROJ_DIR/data/bronze" -name "*.jsonl" -mtime +$RETAIN_DAYS -delete 2>/dev/null || true
find "$PROJ_DIR/data/silver" -name "*.parquet" -mtime +$RETAIN_DAYS -delete 2>/dev/null || true
find "$PROJ_DIR/data/silver" -name "*.csv" -mtime +$RETAIN_DAYS -delete 2>/dev/null || true
find "$PROJ_DIR/logs" -name "scrape_*.log" -mtime +$RETAIN_DAYS -delete 2>/dev/null || true

echo "[$(date '+%Y-%m-%d %H:%M:%S')] 🗑️  Cleanup done (removed files older than ${RETAIN_DAYS} days)" | tee -a "$LOG_DIR/cron.log"
