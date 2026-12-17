# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Transform Accounts (Silver) - REFACTORED
# MAGIC
# MAGIC **Source:** `bronze.raw_accounts`
# MAGIC **Target:** `silver.accounts` + `silver.QUARANTINE.accounts`

import json
# logging via AuditLogger
from datetime import date, datetime
from dataclasses import dataclass
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F



spark = SparkSession.builder.getOrCreate()
logger = AuditLogger(
    spark=spark,
    notebook_path=dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)

@dataclass
class SilverConfig:
    bronze_table: str = "bronze.raw_accounts"
    target_table: str = "silver.accounts"
    quarantine_table: str = "silver.QUARANTINE.accounts"
    valid_account_types: list = None
    valid_statuses: list = None

    def __post_init__(self):
        if self.valid_account_types is None:
            self.valid_account_types = ['Checking', 'Savings', 'Money Market']
        if self.valid_statuses is None:
            self.valid_statuses = ['Active', 'Inactive', 'Closed']

config = SilverConfig()
logger.info(f"Configuration: {config}")

# COMMAND ----------

try:
    logger.info(f"Reading from {config.bronze_table}...")
    df = spark.table(config.bronze_table)
    row_count = df.count()
    logger.info(f"✅ Read {row_count} records")
except Exception as e:
    logger.error(f"Failed to read bronze: {str(e)}")
    raise

# COMMAND ----------

def clean_data(df: DataFrame) -> DataFrame:
    logger.info("Cleaning data...")
    return df \
        .withColumn("account_id", F.trim(F.col("account_id"))) \
        .withColumn("customer_id", F.trim(F.col("customer_id"))) \
        .withColumn("account_type", F.trim(F.col("account_type"))) \
        .withColumn("currency", F.trim(F.upper(F.col("currency")))) \
        .withColumn("status", F.trim(F.col("status")))

cleaned_df = clean_data(df)
logger.info("✅ Data cleaned")

# COMMAND ----------

def deduplicate(df: DataFrame, key: str) -> DataFrame:
    logger.info(f"Deduplicating by {key}...")
    total_before = df.count()
    df_dedup = df.dropDuplicates([key])
    total_after = df_dedup.count()
    if total_after < total_before:
        logger.warning(f"Removed {total_before - total_after} duplicates")
    return df_dedup

deduped_df = deduplicate(cleaned_df, "account_id")
logger.info(f"After dedup: {deduped_df.count()} records")

# COMMAND ----------

def validate_critical_nulls(df: DataFrame) -> dict:
    logger.info("Validating critical columns...")
    results = {}
    for col in ["account_id", "customer_id"]:
        nulls = df.filter(F.col(col).isNull()).count()
        results[col] = {'nulls': int(nulls)}
    return results

def validate_balance(df: DataFrame) -> dict:
    logger.info("Validating balance...")
    invalid = df.filter(F.col("balance") < 0).count()
    return {'invalid_negative': int(invalid)}

def validate_type(df: DataFrame, config: SilverConfig) -> dict:
    logger.info("Validating type...")
    invalid = df.filter(~F.col('account_type').isin(config.valid_account_types)).count()
    return {'invalid_type': int(invalid)}

def validate_status(df: DataFrame, config: SilverConfig) -> dict:
    logger.info("Validating status...")
    invalid = df.filter(~F.col('status').isin(config.valid_statuses)).count()
    return {'invalid_status': int(invalid)}

def validate_dates(df: DataFrame) -> dict:
    logger.info("Validating dates...")
    future_dates = df.filter(F.col("opened_date") > F.current_date()).count()
    return {'future_dates': int(future_dates)}

null_validation = validate_critical_nulls(deduped_df)
balance_validation = validate_balance(deduped_df)
type_validation = validate_type(deduped_df, config)
status_validation = validate_status(deduped_df, config)
date_validation = validate_dates(deduped_df)

logger.info("✅ Validations complete")

# COMMAND ----------

def identify_quarantine_records(df: DataFrame, config: SilverConfig) -> DataFrame:
    logger.info("Identifying quarantine records...")
    quarantine_condition = \
        F.col('account_id').isNull() | \
        F.col('customer_id').isNull() | \
        (F.col("balance") < 0) | \
        ~F.col('account_type').isin(config.valid_account_types) | \
        ~F.col('status').isin(config.valid_statuses) | \
        (F.col("opened_date") > F.current_date())

    quarantine_df = df.filter(quarantine_condition) \
        .withColumn("quarantine_reason", F.lit("VALIDATION_FAILED")) \
        .withColumn("quarantine_timestamp", F.current_timestamp()) \
        .withColumn("quarantine_status", F.lit("PENDING_REVIEW"))

    count = quarantine_df.count()
    logger.info(f"Identified {count} records for quarantine")
    return quarantine_df

def get_valid_records(df: DataFrame, config: SilverConfig) -> DataFrame:
    logger.info("Extracting valid records...")
    valid_condition = \
        F.col('account_id').isNotNull() & \
        F.col('customer_id').isNotNull() & \
        (F.col("balance") >= 0) & \
        F.col('account_type').isin(config.valid_account_types) & \
        F.col('status').isin(config.valid_statuses) & \
        (F.col("opened_date") <= F.current_date())

    valid_df = df.filter(valid_condition)
    count = valid_df.count()
    logger.info(f"Extracted {count} valid records")
    return valid_df

quarantine_df = identify_quarantine_records(deduped_df, config)
valid_df = get_valid_records(deduped_df, config)

quarantine_count = quarantine_df.count()
valid_count = valid_df.count()
logger.info(f"Data split: {valid_count} valid, {quarantine_count} quarantine")

# COMMAND ----------

try:
    schema_name = config.target_table.split(".")[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}.QUARANTINE")

    logger.info(f"Writing {valid_count} valid records to {config.target_table}...")
    valid_df.write \
        .format("delta") \
        .mode("overwrite") \
        .partitionBy("load_date") \
        .option("mergeSchema", "true") \
        .option("txnAppId", "silver_transform_accounts") \
        .saveAsTable(config.target_table)

    logger.info(f"✅ Successfully written {valid_count} valid records")

    if quarantine_count > 0:
        logger.info(f"Writing {quarantine_count} quarantine records to {config.quarantine_table}...")
        quarantine_df.write \
            .format("delta") \
            .mode("append") \
            .partitionBy("load_date") \
            .option("mergeSchema", "true") \
            .option("txnAppId", "silver_quarantine_accounts") \
            .saveAsTable(config.quarantine_table)

        logger.info(f"✅ Successfully written {quarantine_count} quarantine records")
    else:
        logger.info("✅ No quarantine records")

except Exception as e:
    logger.error(f"Write failed: {str(e)}")
    raise

# COMMAND ----------

summary = {
    "source_table": config.bronze_table,
    "target_table": config.target_table,
    "quarantine_table": config.quarantine_table,
    "records_read": row_count,
    "records_valid": valid_count,
    "records_quarantined": quarantine_count,
    "quality_pass_rate_pct": round((valid_count / row_count * 100), 2) if row_count > 0 else 0,
    "validation": {
        "critical_nulls": null_validation,
        "balance": balance_validation,
        "account_type": type_validation,
        "status": status_validation,
        "dates": date_validation,
    },
    "status": "SUCCESS",
    "timestamp": datetime.now().isoformat(),
}

print("\n" + "=" * 70)
print("SILVER TRANSFORMATION SUMMARY - accounts")
print("=" * 70)
print(json.dumps(summary, indent=2, default=str))
print("=" * 70)

dbutils.notebook.exit(json.dumps(summary, default=str))
