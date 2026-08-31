from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = PROJECT_ROOT / "src"
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
CLEAN_DIR = DATA_DIR / "cleaned"
OUTPUT_DIR = DATA_DIR / "output"
QUALITY_DIR = DATA_DIR / "quality"

REQUIRED_RAW_FILES = [
    "olist_customers_dataset.csv",
    "olist_geolocation_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_orders_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "product_category_name_translation.csv",
]

REQUIRED_CLEANED_FILES = [
    "olist_customers_dataset_clean_parquet",
    "olist_orders_dataset_clean_parquet",
    "olist_order_payments_dataset_clean_parquet",
    "olist_order_reviews_dataset_clean_parquet",
    "olist_order_items_dataset_clean_parquet",
    "olist_products_dataset_clean_parquet",
    "olist_sellers_dataset_clean_parquet",
]
