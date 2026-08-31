from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parent
OUTPUT_DIR = ROOT / "data" / "output" / "final"


def validate_final_data(df, expected_columns=None, required_numeric_columns=None):
    if expected_columns is None:
        expected_columns = []
    if required_numeric_columns is None:
        required_numeric_columns = []

    if df is None:
        raise ValueError("Final dataset is None")

    row_count = df.count()
    print(f"Final dataset row count: {row_count}")
    if row_count == 0:
        raise ValueError("Final dataset is empty")

    missing_cols = [col for col in expected_columns if col not in df.columns]
    if missing_cols:
        raise ValueError(f"Final dataset missing expected columns: {missing_cols}")

    for col in expected_columns:
        null_count = df.filter(F.col(col).isNull() | (F.col(col).cast("string") == "")).count()
        print(f"{col}: null/empty count = {null_count}")
        if null_count > 0:
            raise ValueError(f"Column '{col}' contains null/empty values")

    for col in required_numeric_columns:
        if col not in df.columns:
            raise ValueError(f"Numeric validation column '{col}' is missing")

        negatives = df.filter(F.col(col) < 0).count()
        print(f"{col}: negative count = {negatives}")
        if negatives > 0:
            raise ValueError(f"Column '{col}' contains negative values")

    return True


if __name__ == "__main__":
    spark = SparkSession.builder.appName("validate_final_data").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    final_df = spark.read.parquet(str(OUTPUT_DIR))

    validate_final_data(
        final_df,
        expected_columns=["customer_state", "avg_delivery_days"],
        required_numeric_columns=["avg_delivery_days"],
    )

    print("Final dataset validation passed.")
    final_df.show(20, truncate=False)

    spark.stop()
