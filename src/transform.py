from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

ROOT = Path(__file__).resolve().parent.parent
CLEAN_DIR = ROOT / "data" / "cleaned"
OUTPUT_DIR = ROOT / "data" / "output"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

spark = SparkSession.builder.appName("olist_transform").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def read_clean_parquet(filename: str):
    return spark.read.parquet(str(CLEAN_DIR / filename))


def explain_join(label, left_df, right_df, join_key):
    joined = left_df.join(right_df, join_key, "inner")
    print(f"\n==== {label} ====")
    joined.explain(mode="extended")
    return joined


# Load cleaned data
customers = read_clean_parquet("olist_customers_dataset_clean_parquet")
orders = read_clean_parquet("olist_orders_dataset_clean_parquet")
payments = read_clean_parquet("olist_order_payments_dataset_clean_parquet")
reviews = read_clean_parquet("olist_order_reviews_dataset_clean_parquet")
order_items = read_clean_parquet("olist_order_items_dataset_clean_parquet")
sellers = read_clean_parquet("olist_sellers_dataset_clean_parquet")
products = read_clean_parquet("olist_products_dataset_clean_parquet")

# Stage 2: Join orders -> customers -> aggregated payments
orders_customers = explain_join(
    "orders + customers",
    orders,
    customers,
    "customer_id"
)

payment_agg = (
    payments
    .groupBy("order_id")
    .agg(
        F.sum("payment_value").alias("total_paid"),
        F.count("*").alias("payment_count"),
        F.max("payment_installments").alias("max_payment_installments")
    )
)

orders_customers_payments = explain_join(
    "orders_customers + payment_agg",
    orders_customers,
    payment_agg,
    "order_id"
)

orders_customers_payments_reviews = explain_join(
    "orders_customers_payments + reviews",
    orders_customers_payments,
    reviews,
    "order_id"
)

# Window function: rank customers by spend
customer_order_totals = (
    order_items
    .groupBy("order_id")
    .agg(F.sum("price").alias("order_total"))
)

customer_spend = (
    orders
    .join(customer_order_totals, "order_id", "inner")
    .groupBy("customer_id")
    .agg(F.sum("order_total").alias("total_spend"))
)

window_spec = Window.orderBy(F.desc("total_spend"))
ranked_customers = (
    customer_spend
    .withColumn("customer_rank", F.rank().over(window_spec))
    .orderBy("customer_rank")
)

print("\n==== Ranked customers by total spend ====")
ranked_customers.show(10, truncate=False)

# Avg delivery time by state
customer_state = customers.select("customer_id", "customer_state")

orders_with_state = orders.join(customer_state, "customer_id", "inner")

orders_with_delivery = (
    order_items
    .join(
        orders_with_state.select(
            "order_id",
            "customer_id",
            "customer_state",
            "order_purchase_timestamp",
            "order_delivered_customer_date"
        ),
        "order_id",
        "inner"
    )
    .withColumn(
        "delivery_days",
        F.round(
            (F.unix_timestamp("order_delivered_customer_date") - F.unix_timestamp("order_purchase_timestamp")) / 86400.0,
            2
        )
    )
)

avg_delivery_by_state = (
    orders_with_delivery
    .groupBy("customer_state")
    .agg(F.avg("delivery_days").alias("avg_delivery_days"))
    .withColumn("avg_delivery_days", F.round(F.col("avg_delivery_days"), 2))
    .orderBy(F.desc("avg_delivery_days"))
)

print("\n==== Avg delivery time by state ====")
avg_delivery_by_state.show(10, truncate=False)

# Optional stretch: rolling 30-day order count
daily_orders = (
    orders
    .filter(F.col("order_purchase_timestamp").isNotNull())
    .withColumn("order_date", F.to_date("order_purchase_timestamp"))
    .groupBy("order_date")
    .count()
    .orderBy("order_date")
)

rolling_window = Window.orderBy("order_date").rowsBetween(-29, 0)
rolling_30_day_orders = (
    daily_orders
    .withColumn("rolling_30_day_orders", F.sum("count").over(rolling_window))
)

print("\n==== Rolling 30-day order count ====")
rolling_30_day_orders.show(10, truncate=False)

# Final output, partitioned by state
final_output = avg_delivery_by_state
final_output.write.mode("overwrite").partitionBy("customer_state").parquet(str(OUTPUT_DIR / "final"))
print(f"\nSaved final partitioned parquet to: {OUTPUT_DIR / 'final'}")

spark.stop()