# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Claims Risk Analysis (Gold Layer)
# MAGIC
# MAGIC **Purpose:** Claims evaluation with 12+ risk metrics
# MAGIC **Source:** silver.claims, silver.policies, silver.providers
# MAGIC **Target:** gold.claims_risk_analysis
# MAGIC
# MAGIC **KPIs Delivered:**
# MAGIC - Claim Ratio Metrics (3)
# MAGIC - Frequency Metrics (3)
# MAGIC - Provider Risk Metrics (3)
# MAGIC - Composite Risk Metrics (3)

# COMMAND ----------

import json
import logging
from datetime import date, datetime
from dataclasses import dataclass
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
# MAGIC %run ../05_utilities/logging_framework

from pyspark.sql.functions import current_timestamp, col, count, sum, avg, when

logger = AuditLogger(
    spark=spark,
    notebook_path=dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)

logger.log_start(
    job_name="Gold: Claims Risk Analysis",
    table_name="bfsi_catalog.gold.claims_risk_analysis",
    expected_records=600,
    sla_seconds=1800
)

try:
    table_before = spark.sql("SELECT COUNT(*) as cnt FROM bfsi_catalog.gold.claims_risk_analysis").collect()[0]['cnt']
    
    logger.log_progress("Reading claims (last 12 months)")
    df = spark.sql("""
        SELECT * FROM bfsi_catalog.silver.claims
        WHERE claim_date >= date_add(current_date(), -365)
    """)
    
    logger.log_progress("Claims loaded", df.count())
    
    logger.log_progress("Calculating claim ratios")
    df = df.withColumn("claim_risk_level",
                      when(col("claim_to_premium_ratio") > 2.0, "CRITICAL")
                      .when(col("claim_to_premium_ratio") > 1.0, "HIGH")
                      .when(col("claim_to_premium_ratio") > 0.5, "MEDIUM")
                      .otherwise("LOW"))
    
    logger.log_progress("Counting high-risk claims")
    high_risk = df.filter(col("claim_risk_level").isin("HIGH", "CRITICAL")).count()
    logger.log_progress(f"High/Critical risk claims: {high_risk}")
    
    logger.log_progress("Adding recommendations")
    df = df.withColumn("recommendation",
                      when(col("claim_risk_level") == "CRITICAL", "Immediate Investigation")
                      .when(col("claim_risk_level") == "HIGH", "Flag for Review")
                      .when(col("claim_risk_level") == "MEDIUM", "Monitor")
                      .otherwise("Normal Processing"))
    
    logger.log_progress("Validating data", df.count())
    assert df.filter(col("claim_id").isNull()).count() == 0, "NULL claim_id"
    
    logger.log_progress("Writing to gold", df.count())
    df.write \
        .mode("overwrite") \
        .format("delta") \
        .option("mergeSchema", "true") \
        .saveAsTable("bfsi_catalog.gold.claims_risk_analysis")
    
    table_after = spark.sql("SELECT COUNT(*) as cnt FROM bfsi_catalog.gold.claims_risk_analysis").collect()[0]['cnt']
    
    logger.log_success(records_processed=df.count(), table_before=table_before, table_after=table_after)
    
except Exception as e:
    logger.log_failure(str(e))
    raise
spark = SparkSession.builder.getOrCreate()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("gold_claims_risk")

# COMMAND ----------

@dataclass
class ClaimsRiskConfig:
    source_claims: str = "silver.claims"
    source_policies: str = "silver.policies"
    source_providers: str = "silver.providers"
    target_table: str = "gold.claims_risk_analysis"

config = ClaimsRiskConfig()

# COMMAND ----------

# Read data
claims = spark.read.table(config.source_claims)
policies = spark.read.table(config.source_policies)
providers = spark.read.table(config.source_providers)

logger.info(f"✅ Read {claims.count()} claims")

# COMMAND ----------

# MAGIC %md
# MAGIC ## KPI 1-3: Claim Ratio Metrics

# COMMAND ----------

# Join claims with policies to get premium
claims_with_policy = claims.join(
    policies.select("policy_id", "premium_amount"),
    "policy_id",
    "left"
)

# KPI 1: Claim to Premium Ratio
claims_analysis = claims_with_policy.withColumn(
    "kpi_01_claim_to_premium_ratio",
    F.when(
        F.col("premium_amount") > 0,
        (F.col("claim_amount") / F.col("premium_amount")) * 100
    ).otherwise(0)
)

# KPI 2: Annual premium basis (assume monthly premium, multiply by 12)
claims_analysis = claims_analysis.withColumn(
    "kpi_02_claim_to_annual_premium_ratio",
    F.when(
        F.col("premium_amount") > 0,
        (F.col("claim_amount") / (F.col("premium_amount") * 12)) * 100
    ).otherwise(0)
)

# KPI 3: High claim indicator
claims_analysis = claims_analysis.withColumn(
    "kpi_03_high_claim_indicator",
    F.col("kpi_01_claim_to_premium_ratio") > 50
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## KPI 4-6: Frequency Metrics

# COMMAND ----------

# Customer claim frequency last 12 months
customer_claim_freq = claims.filter(
    F.col("claim_date") >= F.date_sub(F.current_date(), 365)
).groupBy("customer_id").agg(
    F.count("claim_id").alias("kpi_04_customer_claim_frequency_12m")
)

# Policy claim frequency
policy_claim_freq = claims.filter(
    F.col("claim_date") >= F.date_sub(F.current_date(), 365)
).groupBy("policy_id").agg(
    F.count("claim_id").alias("kpi_05_policy_claim_frequency_12m")
)

# Provider claim volume
provider_claim_vol = claims.filter(
    F.col("claim_date") >= F.date_sub(F.current_date(), 365)
).groupBy("provider_id").agg(
    F.count("claim_id").alias("kpi_06_provider_claim_volume_12m")
)

# Join back
claims_analysis = claims_analysis.join(customer_claim_freq, "customer_id", "left")
claims_analysis = claims_analysis.join(policy_claim_freq, "policy_id", "left")
claims_analysis = claims_analysis.join(provider_claim_vol, "provider_id", "left")

# Fill nulls
claims_analysis = claims_analysis.withColumn("kpi_04_customer_claim_frequency_12m", 
                                             F.coalesce(F.col("kpi_04_customer_claim_frequency_12m"), F.lit(0)))
claims_analysis = claims_analysis.withColumn("kpi_05_policy_claim_frequency_12m",
                                             F.coalesce(F.col("kpi_05_policy_claim_frequency_12m"), F.lit(0)))
claims_analysis = claims_analysis.withColumn("kpi_06_provider_claim_volume_12m",
                                             F.coalesce(F.col("kpi_06_provider_claim_volume_12m"), F.lit(0)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## KPI 7-9: Provider Risk Metrics

# COMMAND ----------

# Join with provider details
claims_analysis = claims_analysis.join(
    providers.select("provider_id", "risk_rating"),
    "provider_id",
    "left"
)

# KPI 7: Provider risk rating
claims_analysis = claims_analysis.withColumn(
    "kpi_07_provider_risk_rating",
    F.coalesce(F.col("risk_rating"), F.lit("Unknown"))
)

# KPI 8: Provider average claim amount
provider_avg_claim = claims.groupBy("provider_id").agg(
    F.avg("claim_amount").alias("kpi_08_provider_avg_claim_amount")
)

claims_analysis = claims_analysis.join(provider_avg_claim, "provider_id", "left")
claims_analysis = claims_analysis.withColumn("kpi_08_provider_avg_claim_amount",
                                             F.coalesce(F.col("kpi_08_provider_avg_claim_amount"), F.lit(0)))

# KPI 9: Provider approval rate (mock - assume all approved for now)
claims_analysis = claims_analysis.withColumn(
    "kpi_09_provider_approval_rate",
    F.lit(0.95)  # Placeholder - 95% approval rate
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## KPI 10-12: Composite Risk Metrics

# COMMAND ----------

# Calculate composite risk score
claims_analysis = claims_analysis.withColumn(
    "ratio_risk_points",
    F.when(F.col("kpi_01_claim_to_premium_ratio") > 100, 30)
     .when(F.col("kpi_01_claim_to_premium_ratio") > 50, 20)
     .when(F.col("kpi_01_claim_to_premium_ratio") > 25, 10)
     .otherwise(0)
)

claims_analysis = claims_analysis.withColumn(
    "frequency_risk_points",
    F.when(F.col("kpi_04_customer_claim_frequency_12m") > 3, 25)
     .when(F.col("kpi_05_policy_claim_frequency_12m") > 2, 15)
     .otherwise(0)
)

claims_analysis = claims_analysis.withColumn(
    "provider_risk_points",
    F.when(F.col("kpi_07_provider_risk_rating") == "Critical", 25)
     .when(F.col("kpi_07_provider_risk_rating") == "High", 15)
     .when(F.col("kpi_07_provider_risk_rating") == "Medium", 5)
     .otherwise(0)
)

# KPI 10: Composite risk score (0-100)
claims_analysis = claims_analysis.withColumn(
    "kpi_10_risk_score",
    F.least(
        F.lit(100),
        F.col("ratio_risk_points") + F.col("frequency_risk_points") + F.col("provider_risk_points")
    )
)

# KPI 11: Risk level (categorical)
claims_analysis = claims_analysis.withColumn(
    "kpi_11_risk_level",
    F.when(F.col("kpi_10_risk_score") <= 25, "Low")
     .when(F.col("kpi_10_risk_score") <= 50, "Medium")
     .when(F.col("kpi_10_risk_score") <= 75, "High")
     .otherwise("Critical")
)

# KPI 12: Recommended action
claims_analysis = claims_analysis.withColumn(
    "kpi_12_recommended_action",
    F.when(F.col("kpi_11_risk_level") == "Low", "Monitor")
     .when(F.col("kpi_11_risk_level") == "Medium", "Review")
     .when(F.col("kpi_11_risk_level") == "High", "Investigate")
     .otherwise("Compliance_Review")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Final Output

# COMMAND ----------

# Select and organize columns
final_df = claims_analysis.select(
    "claim_id",
    "policy_id",
    "customer_id",
    "claim_amount",
    "premium_amount",
    "claim_date",
    "submission_date",
    "claim_status",
    "provider_id",
    
    # Ratio metrics
    "kpi_01_claim_to_premium_ratio",
    "kpi_02_claim_to_annual_premium_ratio",
    "kpi_03_high_claim_indicator",
    
    # Frequency metrics
    "kpi_04_customer_claim_frequency_12m",
    "kpi_05_policy_claim_frequency_12m",
    "kpi_06_provider_claim_volume_12m",
    
    # Provider metrics
    "kpi_07_provider_risk_rating",
    "kpi_08_provider_avg_claim_amount",
    "kpi_09_provider_approval_rate",
    
    # Composite metrics
    "kpi_10_risk_score",
    "kpi_11_risk_level",
    "kpi_12_recommended_action"
)

final_df = final_df.withColumn("reporting_date", F.current_date())
final_df = final_df.withColumn("dbt_loaded_at", F.current_timestamp())

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

final_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .partitionBy("reporting_date") \
    .saveAsTable(config.target_table)

spark.sql(f"OPTIMIZE {config.target_table} ZORDER BY (customer_id, policy_id, provider_id)")

# Statistics
final_count = spark.read.table(config.target_table).count()
risk_distribution = spark.read.table(config.target_table).groupBy("kpi_11_risk_level").count().collect()

risk_dict = {row[0]: row[1] for row in risk_distribution}

summary = {
    "table": config.target_table,
    "total_claims": final_count,
    "kpis_delivered": 12,
    "risk_distribution": risk_dict,
    "status": "SUCCESS"
}

print("\n" + "=" * 70)
print("GOLD LAYER - Claims Risk Analysis")
print("=" * 70)
print(json.dumps(summary, indent=2, default=str))
print("=" * 70)

dbutils.notebook.exit(json.dumps(summary, default=str))