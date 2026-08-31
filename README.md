# Olist Data Pipeline

This project processes Olist e-commerce datasets (https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from raw CSV files into cleaned Parquet files and then builds a final analytics dataset for reporting.

## Project goal

The pipeline does three main things:

1. Ingest raw CSV files
2. Clean and standardize the data
3. Transform the cleaned data into final analytical output

The project is built using PySpark and is designed to be easy to understand for learning and for basic production-style orchestration.

## Folder structure

```text
olist-pipeline/
├── README.md
├── orchestrator.py
├── validate_final_data.py
├── config/
│   └── settings.py
├── data/
│   ├── raw/
│   ├── cleaned/
│   ├── output/
│   └── quality/
├── src/
│   ├── ingest.py
│   ├── transform.py
│   ├── Optimise.py
└── venv/
```

## Main files

### orchestrator.py
This is the main entry point for the project. It runs the pipeline in order:

1. checks raw files
2. runs ingestion
3. validates cleaned output
4. runs transformation
5. optionally runs optimization benchmark

Run it with:

```powershell
python .\orchestrator.py
```

Optional flags:

```powershell
python .\orchestrator.py --run-optimization
python .\orchestrator.py --skip-quality-checks
python .\orchestrator.py --log-level DEBUG
```

### src/ingest.py
This script reads the raw CSV files, cleans the data, and saves Parquet files to the cleaned directory.

It performs tasks like:

- reading CSVs with headers
- applying explicit schemas where needed
- converting date columns to timestamps
- detecting duplicates
- checking null/empty values
- writing cleaned Parquet files

### src/transform.py
This script reads the cleaned Parquet data and creates final analytical output.

Examples include:

- customer spend calculations
- state-level average delivery time
- rolling 30-day order trends
- final partitioned output files

### src/Optimise.py
This is a Spark optimization experiment script. It is useful for learning how broadcast joins, repartitioning, and caching affect performance.

### validate_final_data.py
This script validates the final output dataset before it is considered ready for use.

Typical checks include:

- no empty dataset
- required columns exist
- null-free required fields
- negative values do not appear in numeric metrics

### config/settings.py
This file stores the central project paths and required files.

### dags/olist_pipeline_dag.py
This file is the Airflow version of the pipeline and represents the production orchestration approach.

## Data flow

```text
Raw CSV files
    ↓
Ingest + clean
    ↓
Validated cleaned Parquet files
    ↓
Transform + aggregate
    ↓
Final output Parquet dataset
```

## Windows setup requirements before running the project

Before executing any Spark-related scripts on Windows, make sure the Hadoop / Winutils environment is configured.

You need:

- `HADOOP_HOME` set to your Hadoop binaries folder
- `HADOOP_HOME\bin` added to your `PATH`
- Winutils available for your Spark version

Example:

```powershell
$env:HADOOP_HOME = "C:\hadoop"
$env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"
```

If `winutils.exe` is missing, Spark may fail with Hadoop-related errors when running on Windows.

## Running the project

From the project root:

```powershell
python .\orchestrator.py
```

This will run the project in the correct order.

If you want to inspect the final output manually:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("view_output").getOrCreate()
final_df = spark.read.parquet(r"D:\Python\DE\roadmap\olist-pipeline\data\output\final")
final_df.show(20, truncate=False)
```

## Important notes

- Raw data should remain unchanged.
- Cleaned data is stored in the cleaned folder.
- Final analytics are stored in the output folder.
- Keep the orchestrator as the main trigger for the pipeline.
- The optimization script is optional and is mostly for tuning/performance learning.

## Suggested production pattern

For real deployment, the process would usually be:

1. raw files arrive
2. ingest runs
3. validation runs
4. transform runs
5. output is published
6. optimization runs only when performance testing is needed

## Dependencies

This project uses:

- Python
- PySpark
- Parquet
- Spark SQL

## License

This project is intended for learning and internal use unless you add your own licensing terms.
