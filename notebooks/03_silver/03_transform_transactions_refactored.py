# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Transform Transactions (Silver) - REFACTORED (HIGH VOLUME)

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
    bronze_table: str = "bronze.raw_transactions"
    target_table: str = "silver.transactions"
    quarantine_table: str = "silver.QUARANTINE.transactions"
    valid_types: list = None
    coalesce_partitions: int = 100

    def __post_init__(self):
        if self.valid_types is None:
            self.valid_types = ['Debit', 'Credit']

config = SilverConfig()
logger.info(f"Configuration: {config}")

# Read Bronze
df = spark.table(config.bronze_table)
row_count = df.count()
logger.info(f"✅ Read {row_count} records (HIGH VOLUME)")

# Clean
cleaned_df = df \
    .withColumn("merchant_name", F.trim(F.col("merchant_name"))) \
    .withColumn("merchant_category", F.trim(F.col("merchant_category"))) \
    .withColumn("transaction_type", F.trim(F.col("transaction_type")))
logger.info("✅ Data cleaned")

# Deduplicate
deduped_df = cleaned_df.dropDuplicates(["transaction_id"])
logger.info(f"After dedup: {deduped_df.count()} records")

# Validate
def validate_critical_nulls(df: DataFrame) -> dict:
    results = {}
    for col in ["transaction_id", "account_id", "customer_id"]:
        nulls = df.filter(F.col(col).isNull()).count()
        results[col] = {'nulls': int(nulls)}
    return results

def validate_amount(df: DataFrame) -> dict:
    invalid = df.filter(F.col("amount") <= 0).count()
    return {'invalid_zero_negative': int(invalid)}

def validate_type(df: DataFrame, config: SilverConfig) -> dict:
    invalid = df.filter(~F.col('transaction_type').isin(config.valid_types)).count()
    return {'invalid_type': int(invalid)}

def validate_dates(df: DataFrame) -> dict:
    future_dates = df.filter(F.col("transaction_date") > F.current_timestamp()).count()
    return {'future_dates': int(future_dates)}

validations = {
    "nulls": validate_critical_nulls(deduped_df),
    "amount": validate_amount(deduped_df),
    "type": validate_type(deduped_df, config),
    "dates": validate_dates(deduped_df),
}
logger.info("✅ Validations complete")

# Quarantine separation
quarantine_condition = \
    F.col('transaction_id').isNull() | \
    F.col('account_id').isNull() | \
    F.col('customer_id').isNull() | \
    (F.col("amount") <= 0) | \
    ~F.col('transaction_type').isin(config.valid_types) | \
    (F.col("transaction_date") > F.current_timestamp())

quarantine_df = deduped_df.filter(quarantine_condition) \
    .withColumn("quarantine_reason", F.lit("VALIDATION_FAILED")) \
    .withColumn("quarantine_timestamp", F.current_timestamp()) \
    .withColumn("quarantine_status", F.lit("PENDING_REVIEW"))

valid_df = deduped_df.filter(~quarantine_condition)

quarantine_count = quarantine_df.count()
valid_count = valid_df.count()
logger.info(f"Data split: {valid_count} valid, {quarantine_count} quarantine")

# Write
try:
    schema_name = config.target_table.split(".")[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}.QUARANTINE")

    # Coalesce for performance
    valid_optimized = valid_df.coalesce(config.coalesce_partitions)

    valid_optimized.write \
        .format("delta") \
        .mode("overwrite") \
        .partitionBy("transaction_date") \
        .option("mergeSchema", "true") \
        .option("txnAppId", "silver_transform_transactions") \
        .saveAsTable(config.target_table)

    logger.info(f"✅ Written {valid_count} valid records (coalesced)")

    if quarantine_count > 0:
        quarantine_df.write \
            .format("delta") \
            .mode("append") \
            .partitionBy("load_date") \
            .option("mergeSchema", "true") \
            .option("txnAppId", "silver_quarantine_transactions") \
            .saveAsTable(config.quarantine_table)
        logger.info(f"✅ Written {quarantine_count} quarantine records")

except Exception as e:
    logger.error(f"Write failed: {str(e)}")
    raise

# Summary
summary = {
    "source_table": config.bronze_table,
    "target_table": config.target_table,
    "quarantine_table": config.quarantine_table,
    "records_read": row_count,
    "records_valid": valid_count,
    "records_quarantined": quarantine_count,
    "quality_pass_rate_pct": round((valid_count / row_count * 100), 2) if row_count > 0 else 0,
    "performance": {"coalesce_partitions": config.coalesce_partitions},
    "status": "SUCCESS",
    "timestamp": datetime.now().isoformat(),
}

print("\n" + "=" * 70)
print("SILVER TRANSFORMATION SUMMARY - transactions (HIGH VOLUME)")
print("=" * 70)
print(json.dumps(summary, indent=2, default=str))
print("=" * 70)

dbutils.notebook.exit(json.dumps(summary, default=str))
