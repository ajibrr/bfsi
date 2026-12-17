# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Ingest Transactions (Bronze) - REFACTORED
# MAGIC
# MAGIC **Source:** `/data/raw/transactions/` (CSV / JSON / Parquet)
# MAGIC **Target:** `bronze.raw_transactions` (Delta, partitioned by `load_date`)
# MAGIC
# MAGIC **Purpose:** Preserve raw transaction data (HIGH VOLUME)
# MAGIC - ✅ Schema validation
# MAGIC - ✅ Format detection
# MAGIC - ✅ Metadata tracking
# MAGIC - ✅ Performance optimized (coalesce)
# MAGIC
# MAGIC **NOTE:** Business rule validation happens in SILVER layer

# COMMAND ----------

import json
import traceback
from datetime import date, datetime
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DecimalType, StringType, TimestampType, StructField, StructType

# MAGIC %run ../05_utilities/logging_framework

spark = SparkSession.builder.getOrCreate()
logger = AuditLogger(
    spark=spark,
    notebook_path=dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)

# COMMAND ----------

@dataclass
class BronzeConfig:
    source_path: str = "/data/raw/transactions/"
    target_table: str = "bronze.raw_transactions"
    source_format: str = "auto"
    source_system: str = "payment_gateway_v1"
    write_mode: str = "append"
    coalesce_partitions: int = 100
    read_date: str = ""  # Optional: YYYYMMDD format

    def get_file_pattern(self) -> str:
        """Generate date-aware file pattern"""
        entity = self.source_path.rstrip("/").split("/")[-1]
        if self.read_date:
            return f"{entity}_{self.read_date}*.csv"
        else:
            return f"{entity}_*.csv"

dbutils.widgets.text("source_path", "/data/raw/transactions/", "Source path")
dbutils.widgets.text("target_table", "bronze.raw_transactions", "Target table")
dbutils.widgets.text("source_format", "auto", "Source format")
dbutils.widgets.text("source_system", "payment_gateway_v1", "Source system")
dbutils.widgets.text("read_date", "", "Read date (YYYYMMDD, blank = all files)")

config = BronzeConfig(
    source_path=dbutils.widgets.get("source_path").strip(),
    target_table=dbutils.widgets.get("target_table").strip(),
    source_format=dbutils.widgets.get("source_format").strip().lower(),
    source_system=dbutils.widgets.get("source_system").strip(),
    read_date=dbutils.widgets.get("read_date").strip(),)

logger.info(f"Configuration: {config}")

# COMMAND ----------

TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("account_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("transaction_type", StringType(), False),
    StructField("amount", DecimalType(15, 2), False),
    StructField("transaction_date", TimestampType(), False),
    StructField("merchant_name", StringType(), True),
    StructField("merchant_category", StringType(), True),
    StructField("merchant_location", StringType(), True),
    StructField("description", StringType(), True),
])

# COMMAND ----------

def detect_format(path: str, explicit: str) -> str:
    if explicit in ("csv", "json", "parquet"):
        return explicit
    try:
        files = dbutils.fs.ls(path)
    except Exception as exc:
        raise FileNotFoundError(f"Source path not found: {path}") from exc

    data_files = [f for f in files if not f.name.startswith(("_", "."))]
    if not data_files:
        raise FileNotFoundError(f"No data files: {path}")

    formats = {}
    for suffix, fmt in ((".csv", "csv"), (".json", "json"), (".parquet", "parquet")):
        count = sum(1 for f in data_files if f.name.lower().endswith(suffix))
        if count > 0:
            formats[fmt] = count

    if len(formats) != 1:
        raise ValueError(f"Cannot determine format uniquely: {formats}")

    detected = list(formats.keys())[0]
    logger.info(f"Format: {detected} (HIGH VOLUME - {formats[detected]} files)")
    return detected


# COMMAND ----------

def list_matching_files(base_path: str, pattern: str) -> list:
    """List files matching pattern and warn if multiple exist"""
    try:
        all_files = dbutils.fs.ls(base_path)
        matching = [f for f in all_files
                   if not f.name.startswith(("_", ".")) and pattern.replace("*", "") in f.name]
        if len(matching) > 1:
            logger.warning(f"⚠️  Found {len(matching)} matching files: {[f.name for f in matching]}")
        elif len(matching) == 0:
            raise FileNotFoundError(f"No files matching pattern: {pattern}")
        return matching
    except Exception as e:
        logger.error(f"Failed to list files: {str(e)}")
        raise


resolved_format = detect_format(config.source_path, config.source_format)
file_pattern = config.get_file_pattern()

# List matching files and check for multiples
list_matching_files(config.source_path, file_pattern)

# Read with wildcard pattern
full_path = f"{config.source_path}{file_pattern}"

reader = spark.read.schema(TRANSACTION_SCHEMA)
if resolved_format == "csv":
    reader = reader.option("header", "true").option("delimiter", ",").option("dateFormat", "yyyy-MM-dd HH:mm:ss")

df = reader.format(resolved_format).load(full_path)
row_count = df.count()
logger.info(f"✅ Read {row_count} records (HIGH VOLUME)")

# COMMAND ----------

enriched_df = df \
    .withColumn("load_timestamp", F.current_timestamp()) \
    .withColumn("source_system", F.lit(config.source_system)) \
    .withColumn("source_file_format", F.lit(resolved_format)) \
    .withColumn("load_date", F.lit(date.today().isoformat()).cast(DateType()))

# COMMAND ----------

try:
    schema_name = config.target_table.split(".")[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")

    logger.info(f"Writing {row_count} records (coalesced to {config.coalesce_partitions} partitions)...")

    # Optimize for high volume
    optimized_df = enriched_df.coalesce(config.coalesce_partitions)

    optimized_df.write \
        .format("delta") \
        .mode(config.write_mode) \
        .partitionBy("load_date") \
        .option("mergeSchema", "true") \
        .option("txnAppId", "bronze_ingest_transactions") \
        .saveAsTable(config.target_table)

    logger.info(f"✅ Written {row_count} records (coalesced)")

except Exception as e:
    logger.error(f"Write failed: {str(e)}")
    raise

# COMMAND ----------

summary = {
    "target_table": config.target_table,
    "source_path": config.source_path,
    "file_pattern": file_pattern,
    "records_read": row_count,
    "records_written": row_count,
    "performance": {
        "coalesce_partitions": config.coalesce_partitions,
        "optimization": "High volume - coalesced for fewer files"
    },
    "status": "SUCCESS",
    "note": "Raw data - validation in SILVER layer",
    "timestamp": datetime.now().isoformat(),
}

print(json.dumps(summary, indent=2))
dbutils.notebook.exit(json.dumps(summary, default=str))
