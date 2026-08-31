import os
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast

ROOT = Path(__file__).resolve().parent.parent
CLEAN_DIR = ROOT / "data" / "cleaned"
OUTPUT_DIR = ROOT / "data" / "output"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


spark = SparkSession.builder.appName("olist_optimization").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def timed_action(label, df):
    start = time.time()
    count = df.count()
    elapsed = time.time() - start
    print(f"\n[{label}] rows={count} | time={elapsed:.4f}s")
    return elapsed


def explain_join(label, left_df, right_df, join_key):
    joined = left_df.join(right_df, join_key, "inner")
    print(f"\n==== {label} ====")
    joined.explain(mode="extended")
    return joined


orders = spark.read.parquet(str(CLEAN_DIR / "olist_orders_dataset_clean_parquet"))
products = spark.read.parquet(str(CLEAN_DIR / "olist_products_dataset_clean_parquet"))
order_items = spark.read.parquet(str(CLEAN_DIR / "olist_order_items_dataset_clean_parquet"))
customers = spark.read.parquet(str(CLEAN_DIR / "olist_customers_dataset_clean_parquet"))
sellers = spark.read.parquet(str(CLEAN_DIR / "olist_sellers_dataset_clean_parquet"))

# Join 1: no broadcast hint
join_no_hint = explain_join(
    "products join order_items without broadcast",
    order_items,
    products,
    "product_id"
)
timed_action("no_hint_count", join_no_hint)

# Join 2: with broadcast hint
join_with_hint = explain_join(
    "products join order_items with broadcast",
    order_items,
    broadcast(products),
    "product_id"
)
timed_action("broadcast_count", join_with_hint)

# Repartition vs coalesce
base = order_items.select("order_id", "product_id", "price", "seller_id")

print("\n==== partition tuning ====")
print("before repartition:", base.rdd.getNumPartitions())
repart = base.repartition(8)
print("after repartition(8):", repart.rdd.getNumPartitions())

print("before coalesce:", base.rdd.getNumPartitions())
coalesced = base.coalesce(2)
print("after coalesce(2):", coalesced.rdd.getNumPartitions())

# Cache experiment
df_for_cache = order_items.select("order_id", "product_id", "price", "seller_id")

print("\n==== cache comparison ====")
timed_action("uncached count #1", df_for_cache)
timed_action("uncached count #2", df_for_cache)

cached_df = df_for_cache.cache()
timed_action("cached count #1", cached_df)
timed_action("cached count #2", cached_df)
timed_action("cached count #3", cached_df)

cached_df.unpersist(blocking=True)

# Final aggregated output
final_table = (
    order_items
    .join(orders.select("order_id", "customer_id"), "order_id", "inner")
    .join(customers.select("customer_id", "customer_state"), "customer_id", "inner")
    .join(sellers.select("seller_id", "seller_state"), "seller_id", "inner")
    .groupBy("seller_state")
    .agg(
        F.countDistinct("order_id").alias("order_count"),
        F.round(F.sum("price"), 2).alias("total_revenue"),
        F.round(F.avg("price"), 2).alias("avg_item_price")
    )
)

print("\n==== final aggregated table ====")
final_table.show(10, truncate=False)

final_path = OUTPUT_DIR / "final"
final_table.write.mode("overwrite").partitionBy("seller_state").parquet(str(final_path))
print(f"\nSaved final partitioned Parquet to: {final_path}")

spark.stop()