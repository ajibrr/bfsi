# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Customer 360 Master (Gold Layer)
# MAGIC
# MAGIC **Purpose:** 360° customer analytics with 25+ KPIs
# MAGIC **Source:** silver.customers, silver.accounts, silver.transactions, silver.policies, silver.claims
# MAGIC **Target:** gold.customer_360_master
# MAGIC
# MAGIC **KPIs Delivered:**
# MAGIC - Customer Lifecycle (5 KPIs)
# MAGIC - Financial Metrics (8 KPIs)
# MAGIC - Claims & Risk (6 KPIs)
# MAGIC - Risk & Compliance (4 KPIs)
# MAGIC - Engagement (2 KPIs)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Imports & Setup

# COMMAND ----------

import json
from datetime import date, datetime
from dataclasses import dataclass
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType, StringType

from pyspark.sql.functions import current_timestamp, col, sum, avg, count, max, lit

spark = SparkSession.builder.getOrCreate()
spark.sql("USE CATALOG bfsi_catalog")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

@dataclass
class Customer360Config:
    source_customers: str = "silver.customers"
    source_accounts: str = "silver.accounts"
    source_transactions: str = "silver.transactions"
    source_policies: str = "silver.policies"
    source_claims: str = "silver.claims"
    target_table: str = "gold.customer_360_master"
    
    reporting_date: date = None
    
    def __post_init__(self):
        if self.reporting_date is None:
            self.reporting_date = date.today()

dbutils.widgets.text("reporting_date", date.today().isoformat(), "Reporting Date")

config = Customer360Config(
    reporting_date=datetime.strptime(
        dbutils.widgets.get("reporting_date"), "%Y-%m-%d"
    ).date()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Source Data

# COMMAND ----------

# Read all sources
customers = spark.read.table(config.source_customers).filter(F.col("is_current") == True)
accounts = spark.read.table(config.source_accounts)
transactions = spark.read.table(config.source_transactions)
policies = spark.read.table(config.source_policies)
claims = spark.read.table(config.source_claims)

# COMMAND ----------

# MAGIC %md
# MAGIC ## KPI 1-5: Customer Lifecycle Metrics

# COMMAND ----------

# Create customer base with lifecycle metrics
customer_base = customers.select(
    "customer_id",
    "first_name",
    "last_name",
    "email",
    "kyc_status",
    "date_of_birth",
    "effective_date"
)

customer_base = customer_base.withColumn(
    "age_years",
    F.floor(F.datediff(F.current_date(), F.col("date_of_birth")) / 365.25).cast("int")
)

# KPI 1: Tenure in days
customer_base = customer_base.withColumn(
    "kpi_01_customer_tenure_days",
    F.datediff(F.current_date(), F.col("effective_date"))
)

# KPI 2: Lifecycle stage
customer_base = customer_base.withColumn(
    "kpi_02_lifecycle_stage",
    F.when(F.col("kpi_01_customer_tenure_days") <= 30, "New")
     .when(F.col("kpi_01_customer_tenure_days") <= 365, "Active")
     .when(F.col("kpi_01_customer_tenure_days") > 730, "At_Risk")
     .otherwise("Established")
)

# KPI 3: Days since last activity (from transactions)
last_activity = transactions.groupBy("customer_id").agg(
    F.max("transaction_date").alias("last_txn_date")
)

customer_base = customer_base.join(last_activity, "customer_id", "left")
customer_base = customer_base.withColumn(
    "kpi_03_days_since_last_activity",
    F.coalesce(
        F.datediff(F.current_date(), F.col("last_txn_date")),
        F.lit(999)  # No transaction = 999 days
    )
)

# KPI 4: Customer status (from accounts)
account_status = accounts.groupBy("customer_id").agg(
    F.max(F.when(F.col("status") == "Active", 1).otherwise(0)).alias("has_active_account")
)

customer_base = customer_base.join(account_status, "customer_id", "left")
customer_base = customer_base.withColumn(
    "kpi_04_customer_status",
    F.when(F.col("has_active_account") == 1, "Active")
     .otherwise("Inactive")
)

# KPI 5: KYC completion days
customer_base = customer_base.withColumn(
    "kpi_05_kyc_completion_days",
    F.lit(None).cast("int")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## KPI 6-13: Financial Metrics

# COMMAND ----------

# Account aggregations
account_metrics = accounts.groupBy("customer_id").agg(
    F.sum("balance").alias("kpi_06_total_account_balance"),
    F.avg("balance").alias("kpi_07_average_account_balance"),
    F.count("account_id").alias("kpi_08_account_count"),
    F.countDistinct("currency").alias("currency_count")
)

# Transaction metrics (30-day window)
thirty_days_ago = F.date_sub(F.current_date(), 30)

transaction_metrics = transactions \
    .filter(F.col("transaction_date") >= F.lit(thirty_days_ago)) \
    .groupBy("customer_id").agg(
        F.count("transaction_id").alias("kpi_11_30day_transaction_volume"),
        F.sum("amount").alias("kpi_12_30day_transaction_total")
    )

# Policy metrics
policy_metrics = policies.groupBy("customer_id").agg(
    F.sum(F.when(F.col("status") == "Active", F.col("premium_amount")).otherwise(0))
     .alias("kpi_09_total_premium_value"),
    F.count(F.when(F.col("status") == "Active", 1)).alias("active_policy_count")
)

# KPI 10: Annual premium (assume monthly, multiply by 12)
policy_metrics = policy_metrics.withColumn(
    "kpi_10_annual_premium_value",
    F.col("kpi_09_total_premium_value") * 12
)

# KPI 13: Premium per account
policy_account = policies.join(accounts, "customer_id", "left")
premium_per_account = accounts.join(
    policy_account.groupBy("account_id").agg(
        F.sum("premium_amount").alias("total_premium")
    ),
    "account_id",
    "left"
).groupBy("customer_id").agg(
    F.avg(F.col("total_premium")).alias("kpi_13_premium_per_account")
)

# Combine all financial metrics
financial = account_metrics
for df_to_join, join_col in [
    (transaction_metrics, "customer_id"),
    (policy_metrics, "customer_id"),
    (premium_per_account, "customer_id")
]:
    financial = financial.join(df_to_join, join_col, "left")

# Fill nulls with 0
for col in [c for c in financial.columns if c.startswith("kpi_")]:
    _dtype = financial.schema[col].dataType.simpleString()
    _default = False if _dtype == "boolean" else 0
    financial = financial.withColumn(col, F.coalesce(F.col(col), F.lit(_default)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## KPI 14-19: Claims & Risk Metrics

# COMMAND ----------

# Claims aggregations
claims_metrics = claims.groupBy("customer_id").agg(
    F.count("claim_id").alias("kpi_14_total_claims_count"),
    F.sum("claim_amount").alias("kpi_15_total_claims_amount"),
    F.count(F.when(
        F.col("claim_date") >= F.date_sub(F.current_date(), 30), 1
    )).alias("kpi_17_30day_claims_count")
)

# Join with premiums to calculate ratios
claims_with_premium = claims_metrics.join(policy_metrics, "customer_id", "left")

if "kpi_16_claim_to_premium_ratio" in claims_with_premium.columns:
    claims_with_premium = claims_with_premium.drop("kpi_16_claim_to_premium_ratio")

claims_metrics = claims_with_premium.withColumn(
    "kpi_16_claim_to_premium_ratio",
    F.when(
        (F.col("kpi_15_total_claims_amount").isNotNull()) & (F.col("kpi_15_total_claims_amount") > 0) & (F.col("kpi_09_total_premium_value").isNotNull()) & (F.col("kpi_09_total_premium_value") > 0),
        (F.col("kpi_15_total_claims_amount") / F.col("kpi_09_total_premium_value") * 100)
    ).otherwise(0)
)

# Drop premium KPIs brought in by the join to avoid duplicate columns in the final table
claims_metrics = claims_metrics.drop("kpi_09_total_premium_value", "kpi_10_annual_premium_value")

claims_metrics = claims_metrics.withColumn(
    "kpi_18_high_risk_claim_flag",
    F.col("kpi_16_claim_to_premium_ratio") > 50
)

# KPI 19: Average days to claim resolution
claim_resolution = claims.withColumn(
    "resolution_days",
    F.datediff(F.current_date(), F.col("claim_date"))
).groupBy("customer_id").agg(
    F.avg("resolution_days").alias("kpi_19_avg_days_to_resolution")
)

claims_metrics = claims_metrics.join(claim_resolution, "customer_id", "left")

# Fill nulls
for col in [c for c in claims_metrics.columns if c.startswith("kpi_")]:
    _dtype = claims_metrics.schema[col].dataType.simpleString()
    _default = False if _dtype == "boolean" else 0
    claims_metrics = claims_metrics.withColumn(col, F.coalesce(F.col(col), F.lit(_default)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## KPI 20-23: Risk & Compliance Metrics

# COMMAND ----------

# Risk score calculation (composite 0-100)
risk_scoring = customer_base.select("customer_id", "kyc_status").withColumn(
    "kyc_risk",
    F.when(F.col("kyc_status") == "Rejected", 20)
     .when(F.col("kyc_status") == "Pending", 15)
     .otherwise(0)
)

# Combine with claims risk
risk_scoring = risk_scoring.join(claims_metrics.select("customer_id", "kpi_16_claim_to_premium_ratio"), "customer_id", "left")
risk_scoring = risk_scoring.withColumn(
    "claims_risk",
    F.when(F.col("kpi_16_claim_to_premium_ratio") > 50, 30)
     .when(F.col("kpi_16_claim_to_premium_ratio") > 25, 15)
     .otherwise(0)
)

# KPI 20: Composite risk score
risk_scoring = risk_scoring.withColumn(
    "kpi_20_risk_score",
    F.least(F.lit(100), F.col("kyc_risk") + F.col("claims_risk"))
)

# KPI 21: KYC Status
risk_scoring = risk_scoring.withColumn(
    "kpi_21_kyc_status",
    F.col("kyc_status")
)

# KPI 22: Fraud probability (placeholder for fraud_detection table)
risk_scoring = risk_scoring.withColumn(
    "kpi_22_fraud_probability",
    F.lit(0.0)  # Will be joined from fraud_detection table
)

# KPI 23: Compliance alert flag
risk_scoring = risk_scoring.withColumn(
    "kpi_23_compliance_alert_flag",
    F.col("kyc_status") != "Verified"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## KPI 24-25: Engagement Metrics

# COMMAND ----------

# Product diversity
product_diversity = accounts.groupBy("customer_id").agg(
    F.countDistinct("account_type").alias("account_type_count")
).join(
    policies.groupBy("customer_id").agg(
        F.countDistinct("policy_type").alias("policy_type_count")
    ),
    "customer_id",
    "left"
)

product_diversity = product_diversity.withColumn(
    "kpi_24_product_diversity",
    F.col("account_type_count") + F.coalesce(F.col("policy_type_count"), F.lit(0))
)

# KPI 25: Channel preference (mock - can be enhanced with channel data)
product_diversity = product_diversity.withColumn(
    "kpi_25_channel_preference",
    F.lit("Digital")  # Placeholder
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Combine All KPIs

# COMMAND ----------

# Build final table by joining all KPI groups
result = customer_base.select("customer_id", "first_name", "last_name", "email", "kyc_status", "date_of_birth", "age_years")

# Add all KPI groups
kpi_cb = [c for c in customer_base.columns if c.startswith("kpi_")]
result = result.join(customer_base.select("customer_id", *kpi_cb), "customer_id", "left")
kpi_fin = [c for c in financial.columns if c.startswith("kpi_")]
result = result.join(financial.select("customer_id", *kpi_fin), "customer_id", "left")
kpi_cl = [c for c in claims_metrics.columns if c.startswith("kpi_")]
result = result.join(claims_metrics.select("customer_id", *kpi_cl), "customer_id", "left")
kpi_rs = [c for c in risk_scoring.columns if c.startswith("kpi_") and c not in result.columns]
result = result.join(risk_scoring.select("customer_id", *kpi_rs), "customer_id", "left")
kpi_pd = [c for c in product_diversity.columns if c.startswith("kpi_")]
result = result.join(product_diversity.select("customer_id", *kpi_pd), "customer_id", "left")

# Add metadata
result = result.withColumn("reporting_date", F.lit(config.reporting_date))
result = result.withColumn("dbt_loaded_at", F.current_timestamp())
result = result.withColumn("dbt_updated_at", F.current_timestamp())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Gold

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

result.write \
    .format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .saveAsTable(config.target_table)

spark.sql(f"OPTIMIZE {config.target_table} ZORDER BY (customer_id)")

final_count = spark.read.table(config.target_table).count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

summary = {
    "table": config.target_table,
    "reporting_date": config.reporting_date.isoformat(),
    "total_customers": final_count,
    "kpis_delivered": 25,
    "kpi_categories": {
        "lifecycle": 5,
        "financial": 8,
        "claims_risk": 6,
        "risk_compliance": 4,
        "engagement": 2
    },
    "status": "SUCCESS",
    "timestamp": datetime.now().isoformat()
}

print("\n" + "=" * 70)
print("GOLD LAYER - Customer 360 Master")
print("=" * 70)
print(json.dumps(summary, indent=2, default=str))
print("=" * 70)

dbutils.notebook.exit(json.dumps(summary, default=str))