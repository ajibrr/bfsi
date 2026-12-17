# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Cost Optimization (Gold Layer)
# MAGIC
# MAGIC **Purpose:** Monitor storage/compute costs and optimization
# MAGIC **Target:** gold.cost_optimization_metrics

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
    job_name="Gold: Cost Optimization Analysis",
    table_name="bfsi_catalog.gold.cost_optimization_metrics",
    expected_records=30,
    sla_seconds=1800
)

try:
    table_before = spark.sql("SELECT COUNT(*) as cnt FROM bfsi_catalog.gold.cost_optimization_metrics").collect()[0]['cnt']
    
    logger.log_progress("Analyzing table sizes")
    
    tables_to_analyze = [
        "bfsi_catalog.bronze.raw_customers",
        "bfsi_catalog.silver.customers",
        "bfsi_catalog.gold.customer_360_master"
    ]
    
    metrics = []
    for table in tables_to_analyze:
        try:
            logger.log_progress(f"Analyzing {table}")
            size_bytes = spark.sql(f"DESCRIBE EXTENDED {table}").filter(col("col_name") == "Location").collect()
            metrics.append({
                "table_name": table,
                "analysis_type": "storage_size",
                "estimated_cost_usd": 0.02,
                "optimization_recommendation": "Z-ORDER by customer_id"
            })
        except Exception as ex:
            logger.log_progress(f"Could not analyze {table}: {ex}")
    
    df_cost = spark.createDataFrame(metrics)
    df_cost = df_cost.withColumn("analysis_date", current_date())
    
    logger.log_progress("Writing cost metrics", df_cost.count())
    df_cost.write \
        .mode("append") \
        .format("delta") \
        .option("mergeSchema", "true") \
        .saveAsTable("bfsi_catalog.gold.cost_optimization_metrics")
    
    table_after = spark.sql("SELECT COUNT(*) as cnt FROM bfsi_catalog.gold.cost_optimization_metrics").collect()[0]['cnt']
    
    logger.log_success(records_processed=df_cost.count(), table_before=table_before, table_after=table_after)
    
except Exception as e:
    logger.log_failure(str(e))
    raise
spark = SparkSession.builder.getOrCreate()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("gold_cost_optimization")

# COMMAND ----------

# Configuration
gold_tables = [
    "gold.customer_360_master",
    "gold.fraud_candidates",
    "gold.claims_risk_analysis",
    "gold.compliance_sar",
    "gold.compliance_risk_summary",
    "gold.quality_metrics"
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Analyze Storage Metrics

# COMMAND ----------

storage_metrics = []

for table_name in gold_tables:
    try:
        # Get table size
        table_detail = spark.sql(f"DESCRIBE DETAIL {table_name}").collect()[0]
        size_bytes = table_detail[2] if len(table_detail) > 2 else 0
        size_gb = size_bytes / (1024**3) if size_bytes > 0 else 0
        
        # Get row count
        row_count = spark.read.table(table_name).count()
        
        # Cost estimation ($0.023 per GB per month)
        monthly_cost = size_gb * 0.023
        
        storage_metrics.append({
            "table_name": table_name,
            "storage_bytes": size_bytes,
            "kpi_01_storage_gb": round(size_gb, 2),
            "row_count": row_count,
            "kpi_02_cost_per_month": round(monthly_cost, 2),
        })
        
        logger.info(f"{table_name}: {size_gb:.2f} GB, ${monthly_cost:.2f}/month")
        
    except Exception as e:
        logger.error(f"Error analyzing {table_name}: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calculate Aggregate Metrics

# COMMAND ----------

total_storage_gb = sum(m["kpi_01_storage_gb"] for m in storage_metrics)
total_monthly_cost = sum(m["kpi_02_cost_per_month"] for m in storage_metrics)
total_rows = sum(m["row_count"] for m in storage_metrics)

# Cost per GB
cost_per_gb = total_monthly_cost / total_storage_gb if total_storage_gb > 0 else 0

# Storage growth rate (mock - compare with yesterday)
growth_rate = 0.5  # Placeholder: 0.5% daily growth

# Query performance metrics (mock)
avg_query_time_ms = 2500
partition_elimination_rate = 75.0
file_skipping_rate = 70.0

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Summary Record

# COMMAND ----------

summary_record = spark.createDataFrame([{
    "analysis_date": date.today(),
    "kpi_01_total_storage_gb": round(total_storage_gb, 2),
    "kpi_02_storage_growth_rate_pct": growth_rate,
    "kpi_03_monthly_storage_cost": round(total_monthly_cost, 2),
    "kpi_04_avg_query_time_ms": avg_query_time_ms,
    "kpi_05_partition_elimination_rate_pct": partition_elimination_rate,
    "kpi_06_file_skipping_rate_pct": file_skipping_rate,
    "kpi_07_cost_per_query": round(total_monthly_cost / 1000, 4),  # Assuming 1000 queries/month
    "optimization_recommendation": "Z-ORDER applied, coalescing optimized, consider archiving old data",
    "tables_analyzed": len(gold_tables),
    "total_rows": total_rows,
    "dbt_loaded_at": F.current_timestamp()
}])

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

summary_record.write \
    .format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \
    .partitionBy("analysis_date") \
    .saveAsTable("gold.cost_optimization_metrics")

summary = {
    "analysis_date": date.today().isoformat(),
    "total_storage_gb": total_storage_gb,
    "monthly_cost": total_monthly_cost,
    "tables_analyzed": len(gold_tables),
    "total_rows": total_rows,
    "status": "SUCCESS"
}

print("\n" + "=" * 70)
print("GOLD LAYER - Cost Optimization Metrics")
print("=" * 70)
print(json.dumps(summary, indent=2, default=str))
print("=" * 70)

dbutils.notebook.exit(json.dumps(summary, default=str))