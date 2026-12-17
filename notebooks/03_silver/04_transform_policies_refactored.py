# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Transform Policies (Silver) - REFACTORED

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
    bronze_table: str = "bronze.raw_policies"
    target_table: str = "silver.policies"
    quarantine_table: str = "silver.QUARANTINE.policies"
    valid_types: list = None
    valid_statuses: list = None

    def __post_init__(self):
        if self.valid_types is None:
            self.valid_types = ['Life', 'Health', 'Auto', 'Home']
        if self.valid_statuses is None:
            self.valid_statuses = ['Active', 'Inactive', 'Lapsed']

config = SilverConfig()

# Read
df = spark.table(config.bronze_table)
row_count = df.count()
logger.info(f"✅ Read {row_count} records")

# Clean
cleaned_df = df \
    .withColumn("policy_type", F.trim(F.col("policy_type"))) \
    .withColumn("policy_number", F.trim(F.col("policy_number"))) \
    .withColumn("status", F.trim(F.col("status")))
logger.info("✅ Data cleaned")

# Deduplicate
deduped_df = cleaned_df.dropDuplicates(["policy_id"])
logger.info(f"After dedup: {deduped_df.count()} records")

# Validate
null_validation = {col: {'nulls': int(deduped_df.filter(F.col(col).isNull()).count())}
                   for col in ["policy_id", "customer_id"]}
premium_validation = {'invalid_zero_negative': int(deduped_df.filter(F.col("premium_amount") <= 0).count())}
type_validation = {'invalid_type': int(deduped_df.filter(~F.col('policy_type').isin(config.valid_types)).count())}
status_validation = {'invalid_status': int(deduped_df.filter(~F.col('status').isin(config.valid_statuses)).count())}
date_validation = {
    'future_starts': int(deduped_df.filter(F.col("start_date") > F.current_date()).count()),
    'invalid_range': int(deduped_df.filter((F.col("end_date").isNotNull()) & (F.col("end_date") < F.col("start_date"))).count())
}

logger.info("✅ Validations complete")

# Quarantine separation
quarantine_condition = \
    F.col('policy_id').isNull() | \
    F.col('customer_id').isNull() | \
    (F.col("premium_amount") <= 0) | \
    ~F.col('policy_type').isin(config.valid_types) | \
    ~F.col('status').isin(config.valid_statuses) | \
    (F.col("start_date") > F.current_date()) | \
    ((F.col("end_date").isNotNull()) & (F.col("end_date") < F.col("start_date")))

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

    valid_df.write \
        .format("delta") \
        .mode("overwrite") \
        .partitionBy("start_date") \
        .option("mergeSchema", "true") \
        .option("txnAppId", "silver_transform_policies") \
        .saveAsTable(config.target_table)

    logger.info(f"✅ Written {valid_count} valid records")

    if quarantine_count > 0:
        quarantine_df.write \
            .format("delta") \
            .mode("append") \
            .partitionBy("load_date") \
            .option("mergeSchema", "true") \
            .option("txnAppId", "silver_quarantine_policies") \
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
    "validation": {
        "critical_nulls": null_validation,
        "premium": premium_validation,
        "policy_type": type_validation,
        "status": status_validation,
        "dates": date_validation,
    },
    "status": "SUCCESS",
    "timestamp": datetime.now().isoformat(),
}

print("\n" + "=" * 70)
print("SILVER TRANSFORMATION SUMMARY - policies")
print("=" * 70)
print(json.dumps(summary, indent=2, default=str))
print("=" * 70)

dbutils.notebook.exit(json.dumps(summary, default=str))
