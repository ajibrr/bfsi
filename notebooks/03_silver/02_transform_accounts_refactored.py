# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Transform Accounts (Silver) - REFACTORED
# MAGIC
# MAGIC **Source:** `bronze.raw_accounts`
# MAGIC **Target:** `silver.accounts` + `silver.QUARANTINE.accounts`

import json
from datetime import date, datetime
from dataclasses import dataclass
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()
spark.sql("USE CATALOG bfsi_catalog")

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

# COMMAND ----------

try:
    df = spark.table(config.bronze_table)
    row_count = df.count()
except Exception as e:
    raise

# COMMAND ----------

def clean_data(df: DataFrame) -> DataFrame:
    return df \
        .withColumn("account_id", F.trim(F.col("account_id"))) \
        .withColumn("customer_id", F.trim(F.col("customer_id"))) \
        .withColumn("account_type", F.trim(F.col("account_type"))) \
        .withColumn("currency", F.trim(F.upper(F.col("currency")))) \
        .withColumn("status", F.trim(F.col("status")))

cleaned_df = clean_data(df)

# COMMAND ----------

def deduplicate(df: DataFrame, key: str) -> DataFrame:
    total_before = df.count()
    df_dedup = df.dropDuplicates([key])
    total_after = df_dedup.count()
    if total_after < total_before:
        pass
    return df_dedup

deduped_df = deduplicate(cleaned_df, "account_id")

# COMMAND ----------

def validate_critical_nulls(df: DataFrame) -> dict:
    results = {}
    for col in ["account_id", "customer_id"]:
        nulls = df.filter(F.col(col).isNull()).count()
        results[col] = {'nulls': int(nulls)}
    return results

def validate_balance(df: DataFrame) -> dict:
    invalid = df.filter(F.col("balance") < 0).count()
    return {'invalid_negative': int(invalid)}

def validate_type(df: DataFrame, config: SilverConfig) -> dict:
    invalid = df.filter(~F.col('account_type').isin(config.valid_account_types)).count()
    return {'invalid_type': int(invalid)}

def validate_status(df: DataFrame, config: SilverConfig) -> dict:
    invalid = df.filter(~F.col('status').isin(config.valid_statuses)).count()
    return {'invalid_status': int(invalid)}

def validate_dates(df: DataFrame) -> dict:
    future_dates = df.filter(F.col("opened_date") > F.current_date()).count()
    return {'future_dates': int(future_dates)}

null_validation = validate_critical_nulls(deduped_df)
balance_validation = validate_balance(deduped_df)
type_validation = validate_type(deduped_df, config)
status_validation = validate_status(deduped_df, config)
date_validation = validate_dates(deduped_df)

# COMMAND ----------

def identify_quarantine_records(df: DataFrame, config: SilverConfig) -> DataFrame:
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
    return quarantine_df

def get_valid_records(df: DataFrame, config: SilverConfig) -> DataFrame:
    valid_condition = \
        F.col('account_id').isNotNull() & \
        F.col('customer_id').isNotNull() & \
        (F.col("balance") >= 0) & \
        F.col('account_type').isin(config.valid_account_types) & \
        F.col('status').isin(config.valid_statuses) & \
        (F.col("opened_date") <= F.current_date())

    valid_df = df.filter(valid_condition)
    count = valid_df.count()
    return valid_df

quarantine_df = identify_quarantine_records(deduped_df, config)
valid_df = get_valid_records(deduped_df, config)

quarantine_count = quarantine_df.count()
valid_count = valid_df.count()

# COMMAND ----------

try:
    schema_name = config.target_table.split(".")[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}.QUARANTINE")
    valid_df.write \
        .format("delta") \
        .mode("overwrite") \
        .partitionBy("load_date") \
        .option("mergeSchema", "true") \
        .option("txnAppId", "silver_transform_accounts") \
        .saveAsTable(config.target_table)

    if quarantine_count > 0:
        quarantine_df.write \
            .format("delta") \
            .mode("append") \
            .partitionBy("load_date") \
            .option("mergeSchema", "true") \
            .option("txnAppId", "silver_quarantine_accounts") \
            .saveAsTable(config.quarantine_table)
    else:
        pass

except Exception as e:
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
