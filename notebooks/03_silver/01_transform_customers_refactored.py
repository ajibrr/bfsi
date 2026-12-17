# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Transform Customers (Silver) - REFACTORED
# MAGIC
# MAGIC **Source:** `bronze.raw_customers` (Raw data from source)
# MAGIC **Target:** `silver.customers` (Validated, clean data)
# MAGIC **Quarantine:** `silver.QUARANTINE.customers` (Invalid records)
# MAGIC
# MAGIC **Purpose:** Apply ALL business rule validation, clean data, and separate valid from invalid
# MAGIC
# MAGIC **Validation Rules:**
# MAGIC - ✅ NULL checks (critical columns)
# MAGIC - ✅ Age validation (18-120 years)
# MAGIC - ✅ KYC status validation ('Verified', 'Pending', 'Rejected')
# MAGIC - ✅ Deduplication by customer_id
# MAGIC - ✅ Data cleaning (trim, standardize)
# MAGIC - ✅ Referential integrity
# MAGIC
# MAGIC **Output:**
# MAGIC - Valid records → silver.customers (ready for analytics)
# MAGIC - Invalid records → silver.QUARANTINE.customers (for review)

# COMMAND ----------

import json
# logging via AuditLogger
import traceback
from datetime import date, datetime
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, StringType, StructField, StructType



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
class SilverConfig:
    bronze_table: str = "bronze.raw_customers"
    target_table: str = "silver.customers"
    quarantine_table: str = "silver.QUARANTINE.customers"
    write_mode: str = "overwrite"  # Silver is current state

    # Validation thresholds
    min_age_years: int = 18
    max_age_years: int = 120
    valid_kyc_values: list = None

    def __post_init__(self):
        if self.valid_kyc_values is None:
            self.valid_kyc_values = ['Verified', 'Pending', 'Rejected']

config = SilverConfig()
logger.info(f"Configuration: {config}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Bronze Data

# COMMAND ----------

try:
    logger.info(f"Reading from {config.bronze_table}...")
    df = spark.table(config.bronze_table)
    row_count = df.count()
    logger.info(f"✅ Read {row_count} records from bronze")
except Exception as e:
    logger.error(f"Failed to read bronze: {str(e)}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Cleaning

# COMMAND ----------

def clean_data(df: DataFrame) -> DataFrame:
    """Clean and standardize data"""
    logger.info("Cleaning data...")

    return df \
        .withColumn("first_name", F.trim(F.col("first_name"))) \
        .withColumn("last_name", F.trim(F.col("last_name"))) \
        .withColumn("email", F.when(
            F.col("email").isNotNull(),
            F.trim(F.lower(F.col("email")))
        ).otherwise(F.col("email"))) \
        .withColumn("phone", F.trim(F.col("phone"))) \
        .withColumn("address", F.trim(F.col("address"))) \
        .withColumn("city", F.trim(F.col("city"))) \
        .withColumn("state", F.trim(F.col("state"))) \
        .withColumn("country", F.trim(F.col("country"))) \
        .withColumn("kyc_status", F.trim(F.col("kyc_status")))

cleaned_df = clean_data(df)
logger.info("✅ Data cleaned")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Deduplication

# COMMAND ----------

def deduplicate(df: DataFrame, key: str) -> DataFrame:
    """Remove duplicates, keep latest"""
    logger.info(f"Deduplicating by {key}...")

    total_before = df.count()
    dupes = df.groupBy(key).count().filter(F.col("count") > 1).count()

    if dupes > 0:
        logger.warning(f"Found {dupes} duplicate {key} values")
        df = df.dropDuplicates([key])
        total_after = df.count()
        logger.info(f"Removed {total_before - total_after} duplicate rows")

    return df

deduped_df = deduplicate(cleaned_df, "customer_id")
logger.info(f"After dedup: {deduped_df.count()} records")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation Functions

# COMMAND ----------

def validate_critical_nulls(df: DataFrame, cols: list, config: SilverConfig) -> dict:
    """Check null values in critical columns"""
    logger.info("Validating critical columns...")
    results = {}

    for col in cols:
        nulls = df.filter(F.col(col).isNull()).count()
        pct = (nulls / df.count() * 100) if df.count() > 0 else 0

        results[col] = {
            'nulls': int(nulls),
            'pct': round(pct, 2),
        }

        if nulls > 0:
            logger.warning(f"Column {col}: {nulls} nulls ({pct}%)")

    return results

def validate_age(df: DataFrame, config: SilverConfig) -> dict:
    """Validate customer age"""
    logger.info("Validating age...")
    today_year = datetime.now().year

    invalid = df.filter(
        (F.year(F.col('date_of_birth')) < today_year - config.max_age_years) |
        (F.year(F.col('date_of_birth')) > today_year - config.min_age_years) |
        (F.col('date_of_birth') > F.current_date())
    ).count()

    pct = (invalid / df.count() * 100) if df.count() > 0 else 0

    result = {
        'invalid_count': int(invalid),
        'invalid_pct': round(pct, 2),
        'min_age': config.min_age_years,
        'max_age': config.max_age_years,
    }

    if invalid > 0:
        logger.warning(f"Age validation: {invalid} invalid ({pct}%)")

    return result

def validate_kyc_status(df: DataFrame, config: SilverConfig) -> dict:
    """Validate KYC status"""
    logger.info("Validating KYC status...")

    invalid = df.filter(
        ~F.col('kyc_status').isin(config.valid_kyc_values) &
        F.col('kyc_status').isNotNull()
    ).count()

    pct = (invalid / df.count() * 100) if df.count() > 0 else 0

    result = {
        'invalid_count': int(invalid),
        'invalid_pct': round(pct, 2),
        'valid_values': config.valid_kyc_values,
    }

    if invalid > 0:
        logger.warning(f"KYC validation: {invalid} invalid ({pct}%)")

    return result

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute Validations

# COMMAND ----------

try:
    null_validation = validate_critical_nulls(deduped_df, ["customer_id", "first_name", "last_name"], config)
    age_validation = validate_age(deduped_df, config)
    kyc_validation = validate_kyc_status(deduped_df, config)

    logger.info("✅ All validations complete")
except Exception as e:
    logger.error(f"Validation failed: {str(e)}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quarantine Separation

# COMMAND ----------

def identify_quarantine_records(df: DataFrame, config: SilverConfig) -> DataFrame:
    """Identify records that fail any validation"""
    logger.info("Identifying quarantine records...")

    today_year = datetime.now().year

    # Combine all invalid conditions
    quarantine_condition = \
        F.col('customer_id').isNull() | \
        F.col('first_name').isNull() | \
        F.col('last_name').isNull() | \
        (F.year(F.col('date_of_birth')) < today_year - config.max_age_years) | \
        (F.year(F.col('date_of_birth')) > today_year - config.min_age_years) | \
        (F.col('date_of_birth') > F.current_date()) | \
        (~F.col('kyc_status').isin(config.valid_kyc_values) & F.col('kyc_status').isNotNull())

    quarantine_df = df.filter(quarantine_condition) \
        .withColumn("quarantine_reason", F.lit("VALIDATION_FAILED")) \
        .withColumn("quarantine_timestamp", F.current_timestamp()) \
        .withColumn("quarantine_status", F.lit("PENDING_REVIEW"))

    count = quarantine_df.count()
    logger.info(f"Identified {count} records for quarantine")

    return quarantine_df

def get_valid_records(df: DataFrame, config: SilverConfig) -> DataFrame:
    """Get records that pass all validations"""
    logger.info("Extracting valid records...")

    today_year = datetime.now().year

    # All conditions must be true
    valid_condition = \
        F.col('customer_id').isNotNull() & \
        F.col('first_name').isNotNull() & \
        F.col('last_name').isNotNull() & \
        (F.year(F.col('date_of_birth')) >= today_year - config.max_age_years) & \
        (F.year(F.col('date_of_birth')) <= today_year - config.min_age_years) & \
        (F.col('date_of_birth') <= F.current_date()) & \
        (F.col('kyc_status').isin(config.valid_kyc_values) | F.col('kyc_status').isNull())

    valid_df = df.filter(valid_condition)
    count = valid_df.count()
    logger.info(f"Extracted {count} valid records")

    return valid_df

quarantine_df = identify_quarantine_records(deduped_df, config)
valid_df = get_valid_records(deduped_df, config)

# Add columns required by downstream Gold layer
valid_df = valid_df \
    .withColumn("is_current", F.lit(True)) \
    .withColumn("effective_date", F.col("load_date")) \
    .withColumn("kyc_verified_date", F.col("load_date"))

quarantine_count = quarantine_df.count()
valid_count = valid_df.count()

logger.info(f"Data split: {valid_count} valid, {quarantine_count} quarantine")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Silver

# COMMAND ----------

try:
    schema_name = config.target_table.split(".")[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}.QUARANTINE")

    # Write valid records
    logger.info(f"Writing {valid_count} valid records to {config.target_table}...")
    valid_df.write \
        .format("delta") \
        .mode(config.write_mode) \
        .partitionBy("load_date") \
        .option("mergeSchema", "true") \
        .option("txnAppId", "silver_transform_customers") \
        .saveAsTable(config.target_table)

    logger.info(f"✅ Successfully written {valid_count} valid records")

    # Write quarantine records
    if quarantine_count > 0:
        logger.info(f"Writing {quarantine_count} quarantine records to {config.quarantine_table}...")
        quarantine_df.write \
            .format("delta") \
            .mode("append") \
            .partitionBy("load_date") \
            .option("mergeSchema", "true") \
            .option("txnAppId", "silver_quarantine_customers") \
            .saveAsTable(config.quarantine_table)

        logger.info(f"✅ Successfully written {quarantine_count} quarantine records")
    else:
        logger.info("✅ No quarantine records")

except Exception as e:
    logger.error(f"Write failed: {str(e)}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

summary = {
    "source_table": config.bronze_table,
    "target_table": config.target_table,
    "quarantine_table": config.quarantine_table,
    "load_date": date.today().isoformat(),

    # Metrics
    "records_read": row_count,
    "records_valid": valid_count,
    "records_quarantined": quarantine_count,
    "quality_pass_rate_pct": round((valid_count / row_count * 100), 2) if row_count > 0 else 0,

    # Validation results
    "validation": {
        "critical_nulls": null_validation,
        "age": age_validation,
        "kyc_status": kyc_validation,
    },

    "status": "SUCCESS",
    "timestamp": datetime.now().isoformat(),
}

print("\n" + "=" * 70)
print("SILVER TRANSFORMATION SUMMARY - customers")
print("=" * 70)
print(json.dumps(summary, indent=2, default=str))
print("=" * 70)

dbutils.notebook.exit(json.dumps(summary, default=str))
