# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Transform Providers (Silver) - REFACTORED (REFERENCE TABLE)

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
    bronze_table: str = "bronze.raw_providers"
    target_table: str = "silver.providers"
    quarantine_table: str = "silver.QUARANTINE.providers"
    valid_types: list = None
    valid_ratings: list = None

    def __post_init__(self):
        if self.valid_types is None:
            self.valid_types = ['Hospital', 'Clinic', 'Laboratory', 'Pharmacy']
        if self.valid_ratings is None:
            self.valid_ratings = ['Low', 'Medium', 'High', 'Critical']

config = SilverConfig()

# Read
df = spark.table(config.bronze_table)
row_count = df.count()
logger.info(f"✅ Read {row_count} records (REFERENCE TABLE)")

# Clean
cleaned_df = df \
    .withColumn("provider_name", F.trim(F.col("provider_name"))) \
    .withColumn("provider_type", F.trim(F.col("provider_type"))) \
    .withColumn("risk_rating", F.trim(F.col("risk_rating")))
logger.info("✅ Data cleaned")

# Deduplicate
deduped_df = cleaned_df.dropDuplicates(["provider_id"])
logger.info(f"After dedup: {deduped_df.count()} records")

# Validate
null_validation = {col: {'nulls': int(deduped_df.filter(F.col(col).isNull()).count())}
                   for col in ["provider_id", "provider_name"]}
type_validation = {'invalid_type': int(deduped_df.filter(~F.col('provider_type').isin(config.valid_types)).count())}
rating_validation = {'invalid_rating': int(deduped_df.filter(~F.col('risk_rating').isin(config.valid_ratings)).count())}

logger.info("✅ Validations complete")

# Quarantine separation
quarantine_condition = \
    F.col('provider_id').isNull() | \
    F.col('provider_name').isNull() | \
    ~F.col('provider_type').isin(config.valid_types) | \
    ~F.col('risk_rating').isin(config.valid_ratings)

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

    # No partitioning for reference table
    valid_df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("mergeSchema", "true") \
        .option("txnAppId", "silver_transform_providers") \
        .saveAsTable(config.target_table)

    logger.info(f"✅ Written {valid_count} valid records (REFERENCE TABLE)")

    if quarantine_count > 0:
        quarantine_df.write \
            .format("delta") \
            .mode("append") \
            .partitionBy("load_date") \
            .option("mergeSchema", "true") \
            .option("txnAppId", "silver_quarantine_providers") \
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
    "table_type": "REFERENCE",
    "validation": {
        "critical_nulls": null_validation,
        "provider_type": type_validation,
        "risk_rating": rating_validation,
    },
    "status": "SUCCESS",
    "timestamp": datetime.now().isoformat(),
}

print("\n" + "=" * 70)
print("SILVER TRANSFORMATION SUMMARY - providers (REFERENCE)")
print("=" * 70)
print(json.dumps(summary, indent=2, default=str))
print("=" * 70)

dbutils.notebook.exit(json.dumps(summary, default=str))
