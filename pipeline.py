"""
pipeline.py
-----------
Master orchestrator — runs the full ETL pipeline end to end.

Flow:
  1. Extract  : Read raw CSV from data/raw_sales.csv
  2. Transform: Clean, validate, enrich, aggregate
  3. Load     : Write Silver + Gold layers to CSV + SQLite

Usage:
    python pipeline.py
"""

import os
import sys
import logging
from datetime import datetime

# Add src/ to path so imports work
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "src"))

from extract   import extract_csv
from transform import run_all_transforms
from load      import run_all_loads

# ── Logging setup ────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(),                         # console
        logging.FileHandler("outputs/pipeline.log")     # log file
    ]
)
logger = logging.getLogger(__name__)


# ── Config ───────────────────────────────────────────────────
BASE_DIR   = os.path.dirname(__file__)
SOURCE_CSV = os.path.join(BASE_DIR, "data", "raw_sales.csv")
OUTPUT_DIR = os.path.join(BASE_DIR, "outputs")
DB_PATH    = os.path.join(OUTPUT_DIR, "warehouse.db")

os.makedirs(OUTPUT_DIR, exist_ok=True)


# ── Pipeline ─────────────────────────────────────────────────
def run_pipeline():
    start = datetime.now()
    logger.info("=" * 60)
    logger.info("  SALES ETL PIPELINE — STARTING")
    logger.info(f"  Run time: {start.strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info("=" * 60)

    # ── EXTRACT ──────────────────────────────────────────────
    logger.info("--- PHASE 1: EXTRACT ---")
    df_raw = extract_csv(SOURCE_CSV)
    rows_extracted = len(df_raw)

    # ── TRANSFORM ────────────────────────────────────────────
    logger.info("--- PHASE 2: TRANSFORM ---")
    df_silver, df_quarantine, df_cat_summary, df_city_summary = run_all_transforms(df_raw)

    # ── LOAD ─────────────────────────────────────────────────
    logger.info("--- PHASE 3: LOAD ---")
    run_all_loads(
        df_silver       = df_silver,
        df_quarantine   = df_quarantine,
        df_cat_summary  = df_cat_summary,
        df_city_summary = df_city_summary,
        output_dir      = OUTPUT_DIR,
        db_path         = DB_PATH,
        rows_extracted  = rows_extracted
    )

    # ── SUMMARY ──────────────────────────────────────────────
    elapsed = (datetime.now() - start).total_seconds()
    logger.info("=" * 60)
    logger.info("  PIPELINE COMPLETE")
    logger.info(f"  Rows extracted  : {rows_extracted:,}")
    logger.info(f"  Rows to silver  : {len(df_silver):,}")
    logger.info(f"  Rows quarantined: {len(df_quarantine):,}")
    logger.info(f"  Gold summaries  : category ({len(df_cat_summary)} rows), city ({len(df_city_summary)} rows)")
    logger.info(f"  Total runtime   : {elapsed:.2f} seconds")
    logger.info("=" * 60)

    print("\n✅ Pipeline finished successfully!")
    print(f"   Outputs saved to: {OUTPUT_DIR}/")
    print(f"   SQLite DB at    : {DB_PATH}")
    print(f"   Log file        : {OUTPUT_DIR}/pipeline.log\n")


if __name__ == "__main__":
    run_pipeline()
