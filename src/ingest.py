import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    TimestampType
)


class OlistDataCleaner:
    def __init__(self, project_root: str):
        self.project_root = Path(project_root).resolve()
        self.raw_dir = self.project_root / "data" / "raw"
        self.cleaned_dir = self.project_root / "data" / "cleaned"
        self.cleaned_dir.mkdir(parents=True, exist_ok=True)

        self.spark = (
            SparkSession.builder
            .appName("olist_ingest_clean")
            .getOrCreate()
        )
        self.spark.sparkContext.setLogLevel("WARN")

    def read_csv(self, filename: str, schema=None):
        path = str(self.raw_dir / filename)
        reader = self.spark.read.option("header", True)

        if schema is not None:
            reader = reader.schema(schema)
        else:
            reader = reader.option("inferSchema", True)

        return reader.csv(path)

    def count_nulls(self, df):
        cols = []
        for c in df.columns:
            cols.append(
                F.sum(
                    F.when(F.col(c).isNull() | (F.col(c).cast("string") == ""), 1).otherwise(0)
                ).alias(c)
            )
        return df.select(cols).collect()[0].asDict()

    def fix_date_columns(self, df, date_columns):
        for col in date_columns:
            if col in df.columns:
                df = df.withColumn(col, F.to_timestamp(F.col(col)))
        return df

    def flag_duplicates(self, df, key_col):
        if key_col not in df.columns:
            return df.withColumn("is_duplicate", F.lit(False))

        dup_keys = (
            df.groupBy(key_col)
            .count()
            .filter(F.col("count") > 1)
            .select(key_col)
        )

        df = df.join(
            dup_keys.withColumnRenamed(key_col, "__dup_key"),
            on=F.col(key_col) == F.col("__dup_key"),
            how="left"
        )

        df = df.withColumn(
            "is_duplicate",
            F.when(F.col("__dup_key").isNotNull(), True).otherwise(False)
        ).drop("__dup_key")

        return df

    def save_parquet(self, df, filename: str):
        output_path = self.cleaned_dir / filename
        df.coalesce(1).write.mode("overwrite").parquet(str(output_path))
        print(f"Saved cleaned Parquet to: {output_path}")

    def process_all(self):
        # explicit schemas: orders, customers, payments
        orders_schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_status", StringType(), True),
            StructField("order_purchase_timestamp", StringType(), True),
            StructField("order_approved_at", StringType(), True),
            StructField("order_delivered_carrier_date", StringType(), True),
            StructField("order_delivered_customer_date", StringType(), True),
            StructField("order_estimated_delivery_date", StringType(), True),
        ])

        customers_schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("customer_unique_id", StringType(), True),
            StructField("customer_zip_code_prefix", IntegerType(), True),
            StructField("customer_city", StringType(), True),
            StructField("customer_state", StringType(), True),
        ])

        payments_schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("payment_sequential", IntegerType(), True),
            StructField("payment_type", StringType(), True),
            StructField("payment_installments", IntegerType(), True),
            StructField("payment_value", DoubleType(), True),
        ])

        explicit_schemas = {
            "olist_orders_dataset.csv": orders_schema,
            "olist_customers_dataset.csv": customers_schema,
            "olist_order_payments_dataset.csv": payments_schema,
        }

        date_columns = {
            "olist_orders_dataset.csv": [
                "order_purchase_timestamp",
                "order_approved_at",
                "order_delivered_carrier_date",
                "order_delivered_customer_date",
                "order_estimated_delivery_date",
            ],
            "olist_order_payments_dataset.csv": [],
            "olist_customers_dataset.csv": [],
        }

        for csv_file in sorted(self.raw_dir.glob("*.csv")):
            file_name = csv_file.name
            schema = explicit_schemas.get(file_name)

            df = self.read_csv(file_name, schema=schema)
            print(f"\nProcessing: {file_name}")

            for col in date_columns.get(file_name, []):
                if col in df.columns:
                    df = df.withColumn(col, F.to_timestamp(F.col(col)))

            if "order_id" in df.columns:
                df = self.flag_duplicates(df, "order_id")

            if "customer_id" in df.columns:
                df = self.flag_duplicates(df, "customer_id")

            # Make the time-based analysis usable
            if "order_purchase_timestamp" in df.columns:
                df = df.filter(F.col("order_purchase_timestamp").isNotNull())

            # Keep one policy: drop duplicates for now
            if "is_duplicate" in df.columns:
                df = df.filter(F.col("is_duplicate") == False)

            print("Null counts:")
            print(self.count_nulls(df))

            clean_name = file_name.replace(".csv", "_clean_parquet")
            self.save_parquet(df, clean_name)

    def stop(self):
        self.spark.stop()

if __name__ == "__main__":
    project_root = r"D:\Python\DE\roadmap\olist-pipeline"
    cleaner = OlistDataCleaner(project_root)
    try:
        cleaner.process_all()
    finally:
        cleaner.stop()