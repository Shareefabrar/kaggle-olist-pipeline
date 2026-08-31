#!/usr/bin/env python3
"""Production-style orchestrator for the Olist ETL pipeline.

Execution order:
1. Validate source files exist.
2. Run ingest.py to clean raw CSVs into Parquet.
3. Run quality checks on cleaned outputs.
4. Run transform.py to build reporting tables.
5. Optionally run Optimise.py for tuning analysis.

Usage:
    python orchestrator.py
    python orchestrator.py --run-optimization
    python orchestrator.py --skip-quality-checks
"""

from __future__ import annotations

import argparse
import logging
import subprocess
import sys
from pathlib import Path

from config.settings import (
    CLEAN_DIR,
    OUTPUT_DIR,
    PROJECT_ROOT,
    QUALITY_DIR,
    RAW_DIR,
    REQUIRED_RAW_FILES,
    SRC_DIR,
)


logger = logging.getLogger("olist_orchestrator")


def configure_logging(level: str = "INFO") -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[logging.StreamHandler(sys.stdout)],
    )


def ensure_directories() -> None:
    for directory in [RAW_DIR, CLEAN_DIR, OUTPUT_DIR, QUALITY_DIR, SRC_DIR]:
        directory.mkdir(parents=True, exist_ok=True)
        logger.info("Ensured directory exists: %s", directory)


def check_raw_files() -> None:
    logger.info("Checking raw file inputs...")
    missing = [name for name in REQUIRED_RAW_FILES if not (RAW_DIR / name).exists()]

    if missing:
        raise FileNotFoundError(
            "Missing required raw files: " + ", ".join(missing)
        )

    logger.info("All required raw files were found.")


def run_python_script(script_path: Path, *extra_args: str) -> None:
    if not script_path.exists():
        raise FileNotFoundError(f"Script not found: {script_path}")

    command = [sys.executable, str(script_path), *extra_args]
    logger.info("Running script: %s", " ".join(command))

    result = subprocess.run(command, cwd=str(PROJECT_ROOT), check=False)
    if result.returncode != 0:
        raise RuntimeError(f"Script failed: {script_path} (exit code={result.returncode})")


def run_quality_checks() -> None:
    logger.info("Running cleaned data quality checks...")

    expected_clean_files = [
        "olist_customers_dataset_clean_parquet",
        "olist_orders_dataset_clean_parquet",
        "olist_order_payments_dataset_clean_parquet",
        "olist_order_reviews_dataset_clean_parquet",
        "olist_order_items_dataset_clean_parquet",
        "olist_products_dataset_clean_parquet",
        "olist_sellers_dataset_clean_parquet",
    ]

    missing_clean_files = []
    for file_name in expected_clean_files:
        path = CLEAN_DIR / file_name
        if not path.exists():
            missing_clean_files.append(file_name)

    if missing_clean_files:
        raise FileNotFoundError(
            "Cleaned files missing after ingest: " + ", ".join(missing_clean_files)
        )

    try:
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.appName("olist_quality_checks").getOrCreate()
        spark.sparkContext.setLogLevel("WARN")

        for file_name in expected_clean_files:
            df = spark.read.parquet(str(CLEAN_DIR / file_name))
            row_count = df.count()
            logger.info("Validated %s -> row_count=%s", file_name, row_count)

            if row_count == 0:
                raise ValueError(f"No rows found in cleaned dataset: {file_name}")

            if "customer_id" in df.columns:
                null_customers = df.filter(df["customer_id"].isNull() | (df["customer_id"] == "")).count()
                logger.info("customer_id nulls in %s -> %s", file_name, null_customers)

            if "order_id" in df.columns:
                null_orders = df.filter(df["order_id"].isNull() | (df["order_id"] == "")).count()
                logger.info("order_id nulls in %s -> %s", file_name, null_orders)

        spark.stop()
        logger.info("Quality checks passed successfully.")
    except Exception:
        logger.exception("Quality check failed.")
        raise


def run_ingest() -> None:
    logger.info("Starting data ingestion and cleaning...")
    run_python_script(SRC_DIR / "ingest.py")


def run_transform() -> None:
    logger.info("Starting transformation and analytics step...")
    run_python_script(SRC_DIR / "transform.py")


def run_optimization() -> None:
    logger.info("Starting optimization benchmark...")
    run_python_script(SRC_DIR / "Optimise.py")


def run_pipeline(run_optimization: bool = False, skip_quality_checks: bool = False) -> None:
    configure_logging()
    logger.info("Starting Olist pipeline orchestration")

    ensure_directories()
    check_raw_files()
    run_ingest()

    if not skip_quality_checks:
        run_quality_checks()
    else:
        logger.warning("Skipping quality checks because --skip-quality-checks was used.")

    run_transform()

    if run_optimization:
        run_optimization()

    logger.info("Olist pipeline completed successfully.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Orchestrate the Olist ETL pipeline")
    parser.add_argument(
        "--run-optimization",
        action="store_true",
        help="Also run the Spark optimization benchmark script after the main transform step.",
    )
    parser.add_argument(
        "--skip-quality-checks",
        action="store_true",
        help="Skip the validation step after ingest.",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging verbosity.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    configure_logging(args.log_level)

    try:
        run_pipeline(
            run_optimization=args.run_optimization,
            skip_quality_checks=args.skip_quality_checks,
        )
    except Exception as exc:
        logger.exception("Pipeline failed: %s", exc)
        raise
