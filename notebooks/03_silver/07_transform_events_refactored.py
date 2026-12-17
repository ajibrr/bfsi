# Databricks notebook source
# MAGIC %md
# MAGIC # 07 - Transform Events (Silver) - REFACTORED (IMMUTABLE LOG)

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
    bronze_table: str = "bronze.raw_events"
    target_table: str = "silver.events"
    quarantine_table: str = "silver.QUARANTINE.events"
    valid_event_types: list = None
    valid_entity_types: list = None

    def __post_init__(self):
        if self.valid_event_types is None:
            self.valid_event_types = ['CREATE', 'UPDATE', 'DELETE', 'VIEW', 'EXPORT']
        if self.valid_entity_types is None:
            self.valid_entity_types = ['customer', 'account', 'transaction', 'policy', 'claim']

config = SilverConfig()

# Read
df = spark.table(config.bronze_table)
row_count = df.count()
logger.info(f"✅ Read {row_count} records (IMMUTABLE LOG)")

# Clean
cleaned_df = df \
    .withColumn("event_type", F.trim(F.col("event_type"))) \
    .withColumn("entity_type", F.trim(F.lower(F.col("entity_type")))) \
    .withColumn("entity_id", F.trim(F.col("entity_id")))
logger.info("✅ Data cleaned")

# Deduplicate
deduped_df = cleaned_df.dropDuplicates(["event_id"])
logger.info(f"After dedup: {deduped_df.count()} records")

# Validate
null_validation = {col: {'nulls': int(deduped_df.filter(F.col(col).isNull()).count())}
                   for col in ["event_id", "entity_id", "event_timestamp"]}
type_validation = {'invalid_type': int(deduped_df.filter(~F.col('event_type').isin(config.valid_event_types)).count())}
entity_validation = {'invalid_entity_type': int(deduped_df.filter(~F.col('entity_type').isin(config.valid_entity_types)).count())}
timestamp_validation = {'future_timestamps': int(deduped_df.filter(F.col("event_timestamp") > F.current_timestamp()).count())}

logger.info("✅ Validations complete")

# Quarantine separation
quarantine_condition = \
    F.col('event_id').isNull() | \
    F.col('entity_id').isNull() | \
    F.col('event_timestamp').isNull() | \
    ~F.col('event_type').isin(config.valid_event_types) | \
    ~F.col('entity_type').isin(config.valid_entity_types) | \
    (F.col("event_timestamp") > F.current_timestamp())

quarantine_df = deduped_df.filter(quarantine_condition) \
    .withColumn("quarantine_reason", F.lit("VALIDATION_FAILED")) \
    .withColumn("quarantine_timestamp", F.current_timestamp()) \
    .withColumn("quarantine_status", F.lit("PENDING_REVIEW"))

valid_df = deduped_df.filter(~quarantine_condition) \
    .withColumn("event_date", F.to_date(F.col("event_timestamp")))

quarantine_count = quarantine_df.count()
valid_count = valid_df.count()
logger.info(f"Data split: {valid_count} valid, {quarantine_count} quarantine")

# Write (APPEND-ONLY for immutable log)
try:
    schema_name = config.target_table.split(".")[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}.QUARANTINE")

    # APPEND mode for immutable log (not OVERWRITE)
    valid_df.write \
        .format("delta") \
        .mode("append") \
        .partitionBy("load_date") \
        .option("mergeSchema", "true") \
        .option("txnAppId", "silver_transform_events") \
        .saveAsTable(config.target_table)

    logger.info(f"✅ Written {valid_count} valid records (APPEND-ONLY)")

    if quarantine_count > 0:
        quarantine_df.write \
            .format("delta") \
            .mode("append") \
            .partitionBy("load_date") \
            .option("mergeSchema", "true") \
            .option("txnAppId", "silver_quarantine_events") \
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
    "table_type": "IMMUTABLE_LOG",
    "write_mode": "APPEND",
    "validation": {
        "critical_nulls": null_validation,
        "event_type": type_validation,
        "entity_type": entity_validation,
        "timestamps": timestamp_validation,
    },
    "status": "SUCCESS",
    "timestamp": datetime.now().isoformat(),
}

print("\n" + "=" * 70)
print("SILVER TRANSFORMATION SUMMARY - events (IMMUTABLE LOG)")
print("=" * 70)
print(json.dumps(summary, indent=2, default=str))
print("=" * 70)

dbutils.notebook.exit(json.dumps(summary, default=str))
