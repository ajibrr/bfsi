# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Ingest Accounts (Bronze) - REFACTORED
# MAGIC
# MAGIC **Source:** `/Volumes/bfsi_catalog/default/bfsi_volume/raw/accounts/` (CSV / JSON / Parquet)
# MAGIC **Target:** `bronze.raw_accounts` (Delta, partitioned by `load_date`)
# MAGIC
# MAGIC **Purpose:** Preserve raw account data from source as-is
# MAGIC - ✅ Schema validation only
# MAGIC - ✅ Metadata tracking
# MAGIC - ✅ Immutable data store
# MAGIC
# MAGIC **NOTE:** All business rule validation (balance >= 0, account type enum, etc.) happens in SILVER layer

# COMMAND ----------

import json
import traceback
from datetime import date, datetime
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DecimalType, StringType, StructField, StructType

spark = SparkSession.builder.getOrCreate()
spark.sql("USE CATALOG bfsi_catalog")

# COMMAND ----------

@dataclass
class BronzeConfig:
    """Bronze ingestion configuration with date-aware file pattern matching"""
    source_path: str = "/Volumes/bfsi_catalog/default/bfsi_volume/raw/accounts/"
    target_table: str = "bronze.raw_accounts"
    source_format: str = "auto"
    source_system: str = "banking_core_v1"
    write_mode: str = "append"
    read_date: str = ""  # Optional: YYYYMMDD format for specific date

    def get_file_pattern(self) -> str:
        """Generate date-aware file pattern for wildcard matching"""
        entity = self.source_path.rstrip("/").split("/")[-1]  # e.g., 'accounts'
        if self.read_date:
            return f"{entity}_{self.read_date}*.csv"
        else:
            return f"{entity}_*.csv"

dbutils.widgets.text("source_path", "/Volumes/bfsi_catalog/default/bfsi_volume/raw/accounts/", "Source path")
dbutils.widgets.text("config_path", "", "Config path (optional)")
dbutils.widgets.text("target_table", "bronze.raw_accounts", "Target table")
dbutils.widgets.text("source_format", "auto", "Source format")
dbutils.widgets.text("source_system", "banking_core_v1", "Source system")
dbutils.widgets.text("read_date", "", "Read date (YYYYMMDD, blank = all files)")

_source_path = dbutils.widgets.get("source_path").strip()
_config_path = dbutils.widgets.get("config_path").strip()
if _config_path:
    try:
        import yaml
        with open(_config_path) as _f:
            _path_cfg = yaml.safe_load(_f) or {}
        _resolved = (_path_cfg.get("raw_paths") or {}).get("accounts")
        if _resolved:
            _source_path = _resolved
    except Exception:
        pass

config = BronzeConfig(
    source_path=_source_path,
    target_table=dbutils.widgets.get("target_table").strip(),
    source_format=dbutils.widgets.get("source_format").strip().lower(),
    source_system=dbutils.widgets.get("source_system").strip(),
    read_date=dbutils.widgets.get("read_date").strip(),
)

# COMMAND ----------

ACCOUNT_SCHEMA = StructType([
    StructField("account_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("account_type", StringType(), False),
    StructField("account_number", StringType(), False),
    StructField("balance", DecimalType(15, 2), False),
    StructField("currency", StringType(), False),
    StructField("opened_date", DateType(), False),
    StructField("status", StringType(), False),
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
    return detected

# COMMAND ----------

def list_matching_files(base_path: str, pattern: str) -> list:
    """List files matching pattern and warn if multiple exist"""
    try:
        all_files = dbutils.fs.ls(base_path)
        matching = [f for f in all_files
                   if not f.name.startswith(("_", ".")) and pattern.replace("*", "") in f.name]
        if len(matching) > 1:
            pass
        elif len(matching) == 0:
            raise FileNotFoundError(f"No files matching pattern: {pattern}")
        return matching
    except Exception as e:
        raise

# COMMAND ----------

resolved_format = detect_format(config.source_path, config.source_format)
file_pattern = config.get_file_pattern()

# List matching files and check for multiples
list_matching_files(config.source_path, file_pattern)

# Read with wildcard pattern
full_path = f"{config.source_path}{file_pattern}"
reader = spark.read.schema(ACCOUNT_SCHEMA)
if resolved_format == "csv":
    reader = reader.option("header", "true").option("delimiter", ",").option("dateFormat", "yyyy-MM-dd")

df = reader.format(resolved_format).load(full_path)
row_count = df.count()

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

    enriched_df.write \
        .format("delta") \
        .mode(config.write_mode) \
        .partitionBy("load_date") \
        .option("mergeSchema", "true") \
        .option("txnAppId", "bronze_ingest_accounts") \
        .saveAsTable(config.target_table)
except Exception as e:
    raise

# COMMAND ----------

summary = {
    "target_table": config.target_table,
    "source_path": config.source_path,
    "file_pattern": file_pattern,
    "records_read": row_count,
    "records_written": row_count,
    "status": "SUCCESS",
    "note": "Raw data - validation in SILVER layer",
    "timestamp": datetime.now().isoformat(),
}

print(json.dumps(summary, indent=2, default=str))
dbutils.notebook.exit(json.dumps(summary, default=str))
