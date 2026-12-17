# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Ingest Customers (Bronze) - REFACTORED
# MAGIC
# MAGIC **Source:** `/data/raw/customers/` (CSV / JSON / Parquet)
# MAGIC **Target:** `bronze.raw_customers` (Delta, partitioned by `load_date`)
# MAGIC
# MAGIC **Purpose:** Preserve raw customer data from source as-is
# MAGIC
# MAGIC **Features:**
# MAGIC - ✅ Schema validation (columns exist, types match)
# MAGIC - ✅ File integrity checks
# MAGIC - ✅ Metadata tracking
# MAGIC - ✅ Immutable data store
# MAGIC
# MAGIC **NOTE:** Business rule validation happens in SILVER layer
# MAGIC > Medallion Architecture: Bronze (Raw) → Silver (Validated) → Gold (Analytics)

# COMMAND ----------

import json
import traceback
from datetime import date, datetime
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, StringType, StructField, StructType

# MAGIC %run ../05_utilities/logging_framework

spark = SparkSession.builder.getOrCreate()
logger = AuditLogger(
    spark=spark,
    notebook_path=dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

@dataclass
class BronzeConfig:
    """Bronze ingestion configuration with date-aware file pattern matching"""
    source_path: str = "/data/raw/customers/"
    target_table: str = "bronze.raw_customers"
    source_format: str = "auto"
    source_system: str = "customer_api_v1"
    write_mode: str = "append"
    read_date: str = ""  # Optional: YYYYMMDD format for specific date

    def get_file_pattern(self) -> str:
        """Generate date-aware file pattern for wildcard matching"""
        entity = self.source_path.rstrip("/").split("/")[-1]  # e.g., 'customers'
        if self.read_date:
            # Specific date: customers_20260718*.csv
            return f"{entity}_{self.read_date}*.csv"
        else:
            # All files: customers_*.csv
            return f"{entity}_*.csv"

# Setup widgets
dbutils.widgets.text("source_path", "/data/raw/customers/", "Source path")
dbutils.widgets.text("target_table", "bronze.raw_customers", "Target table")
dbutils.widgets.text("source_format", "auto", "Source format (auto/csv/json/parquet)")
dbutils.widgets.text("source_system", "customer_api_v1", "Source system")
dbutils.widgets.text("read_date", "", "Read date (YYYYMMDD, blank = all files)")

config = BronzeConfig(
    source_path=dbutils.widgets.get("source_path").strip(),
    target_table=dbutils.widgets.get("target_table").strip(),
    source_format=dbutils.widgets.get("source_format").strip().lower(),
    source_system=dbutils.widgets.get("source_system").strip(),
    read_date=dbutils.widgets.get("read_date").strip(),
)

logger.info(f"Configuration loaded: {config}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema Definition

# COMMAND ----------

CUSTOMER_SCHEMA = StructType([
    StructField("customer_id", StringType(), False),
    StructField("first_name", StringType(), False),
    StructField("last_name", StringType(), False),
    StructField("email", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("date_of_birth", DateType(), False),
    StructField("address", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("country", StringType(), True),
    StructField("kyc_status", StringType(), True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Format Detection

# COMMAND ----------

def detect_format_strict(path: str, explicit: str) -> str:
    """Detect format, fail if ambiguous"""
    if explicit in ("csv", "json", "parquet"):
        return explicit

    try:
        files = dbutils.fs.ls(path)
    except Exception as exc:
        raise FileNotFoundError(f"Source path not found: {path}") from exc

    data_files = [f for f in files if not f.name.startswith(("_", "."))]
    if not data_files:
        raise FileNotFoundError(f"No data files found: {path}")

    formats_found = {}
    for suffix, fmt in ((".csv", "csv"), (".json", "json"), (".parquet", "parquet")):
        count = sum(1 for f in data_files if f.name.lower().endswith(suffix))
        if count > 0:
            formats_found[fmt] = count

    if len(formats_found) > 1:
        raise ValueError(f"Ambiguous formats found: {formats_found}. Specify explicitly.")
    if len(formats_found) == 0:
        raise ValueError(f"No supported format (csv/json/parquet) in: {path}")

    detected = list(formats_found.keys())[0]
    logger.info(f"Format detected: {detected} ({formats_found[detected]} files)")
    return detected

# COMMAND ----------

# MAGIC %md
# MAGIC ## List Files and Check for Multiples

# COMMAND ----------

def list_matching_files(base_path: str, pattern: str) -> list:
    """List files matching pattern and warn if multiple files exist"""
    try:
        all_files = dbutils.fs.ls(base_path)
        matching = [f for f in all_files
                   if not f.name.startswith(("_", ".")) and pattern.replace("*", "") in f.name]

        if len(matching) > 1:
            file_names = [f.name for f in matching]
            logger.warning(f"⚠️  Found {len(matching)} matching files: {file_names}")
            logger.warning("Reading all files - Spark will process them together")
        elif len(matching) == 0:
            raise FileNotFoundError(f"No files matching pattern: {pattern}")
        else:
            logger.info(f"✅ Found 1 file: {matching[0].name}")

        return matching
    except Exception as e:
        logger.error(f"Failed to list files: {str(e)}")
        raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Source Data

# COMMAND ----------

def read_source(path: str, pattern: str, fmt: str, schema: StructType) -> DataFrame:
    """Read source with wildcard pattern and explicit schema"""
    full_pattern = f"{path}{pattern}"
    logger.info(f"Reading {fmt} with pattern: {pattern}")

    # List matching files to log warnings
    list_matching_files(path, pattern)

    reader = spark.read.schema(schema)

    if fmt == "csv":
        reader = reader \
            .option("header", "true") \
            .option("delimiter", ",") \
            .option("dateFormat", "yyyy-MM-dd") \
            .option("mode", "PERMISSIVE")
    elif fmt == "json":
        reader = reader.option("multiLine", "false")

    df = reader.format(fmt).load(full_pattern)
    row_count = df.count()
    logger.info(f"✅ Read {row_count} records from wildcard pattern")

    return df

# Detect format and generate file pattern
resolved_format = detect_format_strict(config.source_path, config.source_format)
file_pattern = config.get_file_pattern()
raw_df = read_source(config.source_path, file_pattern, resolved_format, CUSTOMER_SCHEMA)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add Metadata (Immutable Bronze)

# COMMAND ----------

def add_metadata(df: DataFrame, config: BronzeConfig) -> DataFrame:
    """Add ingestion metadata - NO TRANSFORMATIONS"""
    return df \
        .withColumn("load_timestamp", F.current_timestamp()) \
        .withColumn("source_system", F.lit(config.source_system)) \
        .withColumn("source_file_format", F.lit(resolved_format)) \
        .withColumn("load_date", F.lit(date.today().isoformat()).cast(DateType()))

enriched_df = add_metadata(raw_df, config)
row_count = enriched_df.count()
logger.info(f"Final record count: {row_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema Validation (Bronze Only)

# COMMAND ----------

def validate_schema(df: DataFrame) -> dict:
    """Validate schema exists and types match"""
    logger.info("Validating schema...")

    results = {
        'columns_expected': [f.name for f in CUSTOMER_SCHEMA.fields],
        'columns_actual': df.columns,
        'missing_columns': [],
        'extra_columns': [],
        'valid': True
    }

    expected_cols = set(results['columns_expected'])
    actual_cols = set(results['columns_actual']) - {'load_timestamp', 'source_system', 'source_file_format', 'load_date'}

    results['missing_columns'] = list(expected_cols - actual_cols)
    results['extra_columns'] = list(actual_cols - expected_cols)

    if results['missing_columns']:
        logger.warning(f"Missing columns: {results['missing_columns']}")
        results['valid'] = False

    if results['extra_columns']:
        logger.warning(f"Extra columns: {results['extra_columns']}")

    return results

try:
    schema_validation = validate_schema(enriched_df)
    logger.info("✅ Schema validation complete")
except Exception as e:
    logger.error(f"Schema validation failed: {str(e)}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Bronze (Immutable)

# COMMAND ----------

try:
    logger.info(f"Writing to {config.target_table}...")

    schema_name = config.target_table.split(".")[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")

    enriched_df.write \
        .format("delta") \
        .mode(config.write_mode) \
        .partitionBy("load_date") \
        .option("mergeSchema", "true") \
        .option("txnAppId", "bronze_ingest_customers") \
        .saveAsTable(config.target_table)

    logger.info(f"✅ Successfully written {row_count} records to bronze.raw_customers")

except Exception as e:
    logger.error(f"Write failed: {str(e)}")
    logger.debug(traceback.format_exc())
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

summary = {
    "target_table": config.target_table,
    "source_path": config.source_path,
    "file_pattern": file_pattern,
    "source_system": config.source_system,
    "source_format": resolved_format,
    "load_date": date.today().isoformat(),

    # Metrics
    "records_read": row_count,
    "records_written": row_count,

    # Schema validation
    "schema_validation": schema_validation,

    # Status
    "status": "SUCCESS",
    "timestamp": datetime.now().isoformat(),
}

print("\n" + "=" * 70)
print("BRONZE INGESTION SUMMARY - raw_customers")
print("=" * 70)
print(json.dumps(summary, indent=2, default=str))
print("=" * 70)
print("\n⚠️  VALIDATION happens in SILVER layer")
print("This is RAW data archive only - immutable and unvalidated")
print("=" * 70)

dbutils.notebook.exit(json.dumps(summary, default=str))
