# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Compliance Reporting (Gold Layer)
# MAGIC
# MAGIC **Purpose:** Compliance tracking, SAR filing, and compliance metrics
# MAGIC **Source:** silver.customers, silver.transactions, silver.policies
# MAGIC **Target:** gold.compliance_sar, gold.compliance_risk_summary

# COMMAND ----------

import json
import logging
from datetime import date, datetime
from dataclasses import dataclass
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
# MAGIC %run ../05_utilities/logging_framework

from pyspark.sql.functions import current_timestamp, col, count, sum, when, uuid

logger = AuditLogger(
    spark=spark,
    notebook_path=dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)

logger.log_start(
    job_name="Gold: Compliance Reporting (SAR)",
    table_name="bfsi_catalog.gold.compliance_sar",
    expected_records=100,  # Varies
    sla_seconds=1800
)

try:
    table_before = spark.sql("SELECT COUNT(*) as cnt FROM bfsi_catalog.gold.compliance_sar").collect()[0]['cnt']
    
    logger.log_progress("Reading high-value transactions")
    df_high_value = spark.sql("""
        SELECT * FROM bfsi_catalog.silver.transactions
        WHERE amount > 10000
          AND transaction_date >= date_add(current_date(), -30)
    """)
    
    logger.log_progress("High-value transactions found", df_high_value.count())
    
    logger.log_progress("Identifying suspicious patterns")
    sar_records = df_high_value \
        .groupBy("customer_id") \
        .agg(count("*").alias("transaction_count"), sum("amount").alias("total_amount")) \
        .filter(col("transaction_count") >= 3) \
        .withColumn("report_id", uuid()) \
        .withColumn("sar_date", current_date()) \
        .withColumn("sar_reason", lit("Structured Activity")) \
        .withColumn("investigation_status", lit("New"))
    
    sar_count = sar_records.count()
    logger.log_progress(f"SAR records created: {sar_count}")
    
    logger.log_progress("Writing SARs to gold", sar_records.count())
    sar_records.write \
        .mode("append") \
        .format("delta") \
        .option("mergeSchema", "true") \
        .saveAsTable("bfsi_catalog.gold.compliance_sar")
    
    table_after = spark.sql("SELECT COUNT(*) as cnt FROM bfsi_catalog.gold.compliance_sar").collect()[0]['cnt']
    
    logger.log_success(records_processed=sar_records.count(), table_before=table_before, table_after=table_after)
    
except Exception as e:
    logger.log_failure(str(e))
    raise
spark = SparkSession.builder.getOrCreate()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("gold_compliance")

# COMMAND ----------

@dataclass
class ComplianceConfig:
    source_customers: str = "silver.customers"
    source_transactions: str = "silver.transactions"
    source_policies: str = "silver.policies"
    target_sar_table: str = "gold.compliance_sar"
    target_summary_table: str = "gold.compliance_risk_summary"
    
    high_value_threshold: float = 10000.0
    structuring_count_threshold: int = 5

config = ComplianceConfig()

# COMMAND ----------

# Read data
customers = spark.read.table(config.source_customers).filter(F.col("is_current") == True)
transactions = spark.read.table(config.source_transactions)
policies = spark.read.table(config.source_policies)

logger.info(f"✅ Read {customers.count()} customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part A: Identify Suspicious Activity & Create SARs

# COMMAND ----------

# Flag 1: High-value transactions
high_value_txn = transactions.filter(
    F.col("amount") > config.high_value_threshold
).withColumn("suspicious_type", F.lit("High_Value"))

# Flag 2: Rapid transaction sequences (>10 in 24h)
txn_by_day = transactions.withColumn(
    "txn_day",
    F.date_trunc("day", F.col("transaction_date"))
).groupBy("customer_id", "txn_day").agg(
    F.count("transaction_id").alias("daily_count")
)

rapid_txn = txn_by_day.filter(F.col("daily_count") > 10)
rapid_txn_flag = transactions.join(
    rapid_txn.select("customer_id", "txn_day"),
    [F.col("customer_id") == F.col("customer_id"),
     F.date_trunc("day", F.col("transaction_date")) == F.col("txn_day")],
    "inner"
).withColumn("suspicious_type", F.lit("Rapid_Sequence"))

# Flag 3: PEP (Political Exposed Person) - mock based on name/country
pep_flag = customers.withColumn(
    "has_pep_flag",
    F.lit(False)  # Placeholder - would integrate with external PEP list
).filter(F.col("has_pep_flag"))

# Flag 4: Structuring pattern (multiple small transactions summing to large amount)
structuring = transactions.groupBy("customer_id").agg(
    F.count("transaction_id").alias("txn_count"),
    F.sum("amount").alias("total_amount"),
    F.avg("amount").alias("avg_amount")
).filter(
    (F.col("txn_count") > config.structuring_count_threshold) &
    (F.col("total_amount") > 50000) &
    (F.col("avg_amount") < 5000)
)

structuring_flag = transactions.join(
    structuring.select("customer_id"),
    "customer_id",
    "inner"
).withColumn("suspicious_type", F.lit("Structuring"))

# Combine all suspicious activity
suspicious_activity = high_value_txn.select("customer_id", "suspicious_type") \
    .union(rapid_txn_flag.select("customer_id", "suspicious_type")) \
    .union(structuring_flag.select("customer_id", "suspicious_type"))

# Create SAR records
sar_records = suspicious_activity.groupBy("customer_id").agg(
    F.collect_set("suspicious_type").alias("sar_reasons"),
    F.count("*").alias("suspicious_transaction_count")
).join(
    customers.select("customer_id", "kyc_status"),
    "customer_id",
    "inner"
)

sar_records = sar_records.withColumn(
    "report_id",
    F.concat_ws("-", F.lit("SAR"), F.col("customer_id"), F.date_format(F.current_timestamp(), "yyyyMMdd"))
)

sar_records = sar_records.withColumn("sar_date", F.current_date())
sar_records = sar_records.withColumn("submission_date", F.lit(None))
sar_records = sar_records.withColumn("investigation_status", F.lit("New"))
sar_records = sar_records.withColumn("sar_reason", F.element_at(F.col("sar_reasons"), 1))

sar_final = sar_records.select(
    "report_id",
    "customer_id",
    "sar_date",
    "submission_date",
    "sar_reason",
    "suspicious_transaction_count",
    "investigation_status",
    "kyc_status"
).withColumn("dbt_loaded_at", F.current_timestamp())

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

sar_final.write \
    .format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \
    .partitionBy("sar_date") \
    .saveAsTable(config.target_sar_table)

logger.info(f"✅ Created {sar_final.count()} SAR records")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part B: Compliance Risk Summary

# COMMAND ----------

# KPI 1: KYC Metrics
kyc_metrics = customers.groupBy("kyc_status").count()
kyc_pending = customers.filter(F.col("kyc_status") == "Pending").count()
kyc_rejected = customers.filter(F.col("kyc_status") == "Rejected").count()
kyc_verified = customers.filter(F.col("kyc_status") == "Verified").count()
total_customers = customers.count()

kyc_verification_rate = (kyc_verified / total_customers * 100) if total_customers > 0 else 0

# KPI 2-3: SAR Metrics
sar_table = spark.read.table(config.target_sar_table)
sar_ytd = sar_table.filter(F.year(F.col("sar_date")) == F.year(F.current_date())).count()
sar_open = sar_table.filter(F.col("investigation_status") == "New").count()

# KPI 4: Compliance Score
compliance_score = max(0, 100 - (kyc_pending * 5 + kyc_rejected * 10 + sar_open * 15))

# KPI 5-6: Risk level and recommendation
compliance_risk_level = "High" if compliance_score < 80 else ("Medium" if compliance_score < 90 else "Low")
recommended_action = "Immediate_Review" if compliance_score < 80 else "Monitor"

# Create summary record
summary_record = spark.createDataFrame([{
    "reporting_date": date.today(),
    "kpi_01_kyc_pending_count": kyc_pending,
    "kpi_02_kyc_rejected_count": kyc_rejected,
    "kpi_03_kyc_verification_rate": kyc_verification_rate,
    "kpi_04_sar_filed_ytd": sar_ytd,
    "kpi_05_sar_open_count": sar_open,
    "kpi_06_compliance_score": compliance_score,
    "kpi_07_compliance_risk_level": compliance_risk_level,
    "kpi_08_recommended_action": recommended_action,
    "dbt_loaded_at": datetime.now()
}])

summary_record.write \
    .format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .partitionBy("reporting_date") \
    .saveAsTable(config.target_summary_table)

summary = {
    "sar_records_filed": sar_final.count(),
    "kyc_pending": kyc_pending,
    "kyc_rejected": kyc_rejected,
    "kyc_verified": kyc_verified,
    "sar_open": sar_open,
    "compliance_score": compliance_score,
    "compliance_risk_level": compliance_risk_level,
    "status": "SUCCESS"
}

print("\n" + "=" * 70)
print("GOLD LAYER - Compliance Reporting")
print("=" * 70)
print(json.dumps(summary, indent=2, default=str))
print("=" * 70)

dbutils.notebook.exit(json.dumps(summary, default=str))