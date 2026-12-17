# Databricks notebook source
# MAGIC %md
# MAGIC # 07 - Metadata Config (Gold Layer)
# MAGIC
# MAGIC **Purpose:** Self-documenting pipeline configuration
# MAGIC **Target:** gold.metadata_config

# COMMAND ----------

import json
import logging
from datetime import date, datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
# MAGIC %run ../05_utilities/logging_framework

from pyspark.sql.functions import current_timestamp, lit

logger = AuditLogger(
    spark=spark,
    notebook_path=dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)

logger.log_start(
    job_name="Gold: Metadata Configuration",
    table_name="bfsi_catalog.gold.metadata_config",
    expected_records=21,  # 7 sources * 3 schemas
    sla_seconds=1200
)

try:
    table_before = spark.sql("SELECT COUNT(*) as cnt FROM bfsi_catalog.gold.metadata_config").collect()[0]['cnt']
    
    logger.log_progress("Building metadata configuration")
    
    metadata = [
        {
            "source_name": "customers",
            "source_type": "CSV",
            "target_schema": "bronze",
            "target_table": "raw_customers",
            "load_type": "FULL",
            "frequency": "daily",
            "sla_minutes": 30,
            "status": "Active"
        },
        {
            "source_name": "accounts",
            "source_type": "CSV",
            "target_schema": "bronze",
            "target_table": "raw_accounts",
            "load_type": "FULL",
            "frequency": "daily",
            "sla_minutes": 30,
            "status": "Active"
        },
        # ... add more entries
    ]
    
    df_metadata = spark.createDataFrame(metadata)
    df_metadata = df_metadata.withColumn("updated_at", current_timestamp())
    
    logger.log_progress("Writing metadata", df_metadata.count())
    df_metadata.write \
        .mode("overwrite") \
        .format("delta") \
        .option("mergeSchema", "true") \
        .saveAsTable("bfsi_catalog.gold.metadata_config")
    
    table_after = spark.sql("SELECT COUNT(*) as cnt FROM bfsi_catalog.gold.metadata_config").collect()[0]['cnt']
    
    logger.log_success(records_processed=df_metadata.count(), table_before=table_before, table_after=table_after)
    
except Exception as e:
    logger.log_failure(str(e))
    raise
spark = SparkSession.builder.getOrCreate()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("gold_metadata_config")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Define Pipeline Metadata

# COMMAND ----------

pipeline_metadata = [
    {
        "source_name": "raw_customers",
        "source_type": "CSV",
        "target_schema": "bronze",
        "target_table": "raw_customers",
        "load_type": "FULL",
        "frequency": "daily",
        "cron_expression": "0 2 * * *",
        "owner_email": "data-team@company.com",
        "sla_minutes": 60,
        "deduplication_required": True,
        "validation_rules": 5,
        "status": "Active",
        "estimated_rows": 100,
        "success_count_ytd": 250,
        "failure_count_ytd": 2,
        "avg_duration_seconds": 45
    },
    {
        "source_name": "raw_accounts",
        "source_type": "CSV",
        "target_schema": "bronze",
        "target_table": "raw_accounts",
        "load_type": "FULL",
        "frequency": "daily",
        "cron_expression": "0 2 * * *",
        "owner_email": "data-team@company.com",
        "sla_minutes": 60,
        "deduplication_required": True,
        "validation_rules": 5,
        "status": "Active",
        "estimated_rows": 500,
        "success_count_ytd": 250,
        "failure_count_ytd": 1,
        "avg_duration_seconds": 60
    },
    {
        "source_name": "raw_transactions",
        "source_type": "CSV",
        "target_schema": "bronze",
        "target_table": "raw_transactions",
        "load_type": "FULL",
        "frequency": "daily",
        "cron_expression": "0 2 * * *",
        "owner_email": "data-team@company.com",
        "sla_minutes": 120,
        "deduplication_required": True,
        "validation_rules": 6,
        "status": "Active",
        "estimated_rows": 10000,
        "success_count_ytd": 250,
        "failure_count_ytd": 0,
        "avg_duration_seconds": 180
    },
    {
        "source_name": "raw_policies",
        "source_type": "CSV",
        "target_schema": "bronze",
        "target_table": "raw_policies",
        "load_type": "FULL",
        "frequency": "daily",
        "cron_expression": "0 2 * * *",
        "owner_email": "data-team@company.com",
        "sla_minutes": 60,
        "deduplication_required": True,
        "validation_rules": 5,
        "status": "Active",
        "estimated_rows": 300,
        "success_count_ytd": 250,
        "failure_count_ytd": 0,
        "avg_duration_seconds": 50
    },
    {
        "source_name": "raw_claims",
        "source_type": "CSV",
        "target_schema": "bronze",
        "target_table": "raw_claims",
        "load_type": "FULL",
        "frequency": "daily",
        "cron_expression": "0 2 * * *",
        "owner_email": "data-team@company.com",
        "sla_minutes": 60,
        "deduplication_required": True,
        "validation_rules": 6,
        "status": "Active",
        "estimated_rows": 600,
        "success_count_ytd": 250,
        "failure_count_ytd": 1,
        "avg_duration_seconds": 75
    },
    {
        "source_name": "transform_customers",
        "source_type": "Databricks",
        "target_schema": "silver",
        "target_table": "customers",
        "load_type": "FULL",
        "frequency": "daily",
        "cron_expression": "0 4 * * *",
        "owner_email": "data-team@company.com",
        "sla_minutes": 90,
        "deduplication_required": True,
        "validation_rules": 8,
        "status": "Active",
        "estimated_rows": 100,
        "success_count_ytd": 240,
        "failure_count_ytd": 2,
        "avg_duration_seconds": 120
    },
    {
        "source_name": "transform_transactions",
        "source_type": "Databricks",
        "target_schema": "silver",
        "target_table": "transactions",
        "load_type": "FULL",
        "frequency": "daily",
        "cron_expression": "0 4 * * *",
        "owner_email": "data-team@company.com",
        "sla_minutes": 180,
        "deduplication_required": True,
        "validation_rules": 7,
        "status": "Active",
        "estimated_rows": 10000,
        "success_count_ytd": 240,
        "failure_count_ytd": 0,
        "avg_duration_seconds": 300
    },
    {
        "source_name": "customer_360_master",
        "source_type": "Databricks",
        "target_schema": "gold",
        "target_table": "customer_360_master",
        "load_type": "FULL",
        "frequency": "daily",
        "cron_expression": "0 6 * * *",
        "owner_email": "analytics-team@company.com",
        "sla_minutes": 120,
        "deduplication_required": False,
        "validation_rules": 25,
        "status": "Active",
        "estimated_rows": 100,
        "success_count_ytd": 250,
        "failure_count_ytd": 3,
        "avg_duration_seconds": 200
    },
    {
        "source_name": "fraud_detection",
        "source_type": "Databricks",
        "target_schema": "gold",
        "target_table": "fraud_candidates",
        "load_type": "FULL",
        "frequency": "daily",
        "cron_expression": "0 6 * * *",
        "owner_email": "risk-team@company.com",
        "sla_minutes": 120,
        "deduplication_required": False,
        "validation_rules": 9,
        "status": "Active",
        "estimated_rows": 500,
        "success_count_ytd": 250,
        "failure_count_ytd": 0,
        "avg_duration_seconds": 150
    }
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Metadata DataFrame

# COMMAND ----------

# Convert to DataFrame
metadata_df = spark.createDataFrame(pipeline_metadata)

# Add timestamps and calculated fields
metadata_df = metadata_df \
    .withColumn("last_run_timestamp", F.lit(datetime.now()).cast("timestamp")) \
    .withColumn("next_run_timestamp", F.date_add(F.current_date(), 1)) \
    .withColumn("config_date", F.current_date()) \
    .withColumn("updated_at", F.current_timestamp()) \
    .withColumn("success_rate_pct",
        F.when(
            (F.col("success_count_ytd") + F.col("failure_count_ytd")) > 0,
            F.col("success_count_ytd") / (F.col("success_count_ytd") + F.col("failure_count_ytd")) * 100
        ).otherwise(0)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Metadata Config

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

metadata_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .partitionBy("config_date") \
    .saveAsTable("gold.metadata_config")

# Summary
config_count = metadata_df.count()
active_count = metadata_df.filter(F.col("status") == "Active").count()
avg_success_rate = metadata_df.agg(F.avg("success_rate_pct")).collect()[0][0]

summary = {
    "metadata_config_table": "gold.metadata_config",
    "total_pipelines": config_count,
    "active_pipelines": active_count,
    "avg_success_rate_pct": round(avg_success_rate, 2),
    "status": "SUCCESS"
}

print("\n" + "=" * 70)
print("GOLD LAYER - Metadata Config")
print("=" * 70)
print(json.dumps(summary, indent=2, default=str))
print("=" * 70)

dbutils.notebook.exit(json.dumps(summary, default=str))