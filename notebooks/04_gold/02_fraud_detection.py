# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Fraud Detection (Gold Layer)
# MAGIC
# MAGIC **Purpose:** Fraud scoring with 8+ risk indicators
# MAGIC **Source:** silver.transactions, silver.accounts, silver.customers
# MAGIC **Target:** gold.fraud_candidates
# MAGIC
# MAGIC **KPIs Delivered:**
# MAGIC - Velocity Scores (3)
# MAGIC - Amount Deviation (2)
# MAGIC - Geographic Anomaly (2)
# MAGIC - Merchant Category Anomaly (1)
# MAGIC - Composite Fraud Score (1)

# COMMAND ----------

import json
import logging
from datetime import date, datetime, timedelta
from dataclasses import dataclass
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
# MAGIC %run ../05_utilities/logging_framework

from pyspark.sql.functions import current_timestamp, col, sum, avg, stddev, when

logger = AuditLogger(
    spark=spark,
    notebook_path=dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)

logger.log_start(
    job_name="Gold: Fraud Detection Scoring",
    table_name="bfsi_catalog.gold.fraud_candidates",
    expected_records=1000,  # Varies based on detections
    sla_seconds=1800
)

try:
    table_before = spark.sql("SELECT COUNT(*) as cnt FROM bfsi_catalog.gold.fraud_candidates").collect()[0]['cnt']
    
    logger.log_progress("Reading transactions (last 30 days)")
    df = spark.sql("""
        SELECT * FROM bfsi_catalog.silver.transactions
        WHERE transaction_date >= date_add(current_date(), -30)
    """)
    
    logger.log_progress("Transactions loaded", df.count())
    
    logger.log_progress("Calculating velocity score")
    # Velocity: transactions per 24h per account
    df_velocity = spark.sql("""
        SELECT account_id, 
               DATE(transaction_date) as txn_date,
               COUNT(*) as daily_txns
        FROM bfsi_catalog.silver.transactions
        WHERE transaction_date >= date_add(current_date(), -30)
        GROUP BY account_id, DATE(transaction_date)
    """)
    
    logger.log_progress("Calculating amount deviation")
    # Amount: deviation from 90-day average
    df_amount = spark.sql("""
        SELECT account_id,
               AVG(amount) as avg_amount,
               STDDEV(amount) as stddev_amount
        FROM bfsi_catalog.silver.transactions
        WHERE transaction_date >= date_add(current_date(), -90)
        GROUP BY account_id
    """)
    
    logger.log_progress("Scoring transactions")
    df_scored = df.join(df_amount, on="account_id", how="left") \
                  .withColumn("fraud_probability", 
                             (when(col("amount") > col("avg_amount") + (col("stddev_amount") * 2), 0.5)
                              .otherwise(0.0)))
    
    logger.log_progress("Flagging suspicious transactions")
    df_flagged = df_scored.withColumn("fraud_flag", when(col("fraud_probability") > 0.6, True).otherwise(False))
    
    fraud_count = df_flagged.filter(col("fraud_flag") == True).count()
    logger.log_progress(f"Flagged {fraud_count} potential fraud transactions")
    
    logger.log_progress("Writing to gold", df_flagged.count())
    df_flagged.write \
        .mode("overwrite") \
        .format("delta") \
        .option("mergeSchema", "true") \
        .saveAsTable("bfsi_catalog.gold.fraud_candidates")
    
    table_after = spark.sql("SELECT COUNT(*) as cnt FROM bfsi_catalog.gold.fraud_candidates").collect()[0]['cnt']
    
    logger.log_success(records_processed=df_flagged.count(), table_before=table_before, table_after=table_after)
    
except Exception as e:
    logger.log_failure(str(e))
    raise
spark = SparkSession.builder.getOrCreate()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("gold_fraud_detection")

# COMMAND ----------

@dataclass
class FraudDetectionConfig:
    source_transactions: str = "silver.transactions"
    source_accounts: str = "silver.accounts"
    source_customers: str = "silver.customers"
    target_table: str = "gold.fraud_candidates"
    
    lookback_days: int = 30
    velocity_threshold: int = 10
    z_score_threshold: float = 3.0

dbutils.widgets.text("lookback_days", "30", "Lookback days")

config = FraudDetectionConfig(
    lookback_days=int(dbutils.widgets.get("lookback_days"))
)

# COMMAND ----------

# Read data
txn = spark.read.table(config.source_transactions)
accounts = spark.read.table(config.source_accounts)
customers = spark.read.table(config.source_customers).filter(F.col("is_current") == True)

# Focus on recent transactions
recent_txn = txn.filter(
    F.col("transaction_date") >= F.date_sub(F.current_date(), config.lookback_days)
)

logger.info(f"✅ Read {recent_txn.count()} recent transactions")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Velocity Scores (KPI 1-3)

# COMMAND ----------

# 24-hour transaction count
velocity_24h = recent_txn.withColumn(
    "txn_day",
    F.date_trunc("day", F.col("transaction_date"))
).groupBy("customer_id", "account_id", "txn_day").agg(
    F.count("transaction_id").alias("kpi_01_transaction_count_24h"),
    F.sum("amount").alias("amount_24h")
)

# Calculate baseline (90-day average per day)
baseline_90d = txn.filter(
    F.col("transaction_date") >= F.date_sub(F.current_date(), 90)
).groupBy("customer_id", "account_id").agg(
    F.avg(F.count("transaction_id")).over(
        Window.partitionBy("customer_id", "account_id")
        .orderBy("transaction_date").rangeBetween(-86400 * 90, 0)
    ).alias("baseline_count_90d"),
    F.stddev(F.count("transaction_id")).over(
        Window.partitionBy("customer_id", "account_id")
        .orderBy("transaction_date").rangeBetween(-86400 * 90, 0)
    ).alias("stddev_count_90d")
)

# Velocity score
velocity_24h = velocity_24h.join(baseline_90d, ["customer_id", "account_id"], "left")
velocity_24h = velocity_24h.withColumn(
    "kpi_02_velocity_score",
    F.when(
        F.col("baseline_count_90d") > 0,
        F.least(F.lit(100), 
            (F.col("kpi_01_transaction_count_24h") / F.col("baseline_count_90d")) * 30
        )
    ).otherwise(F.col("kpi_01_transaction_count_24h") * 10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Amount Deviation Scores (KPI 4-5)

# COMMAND ----------

# 90-day baseline amount
amount_baseline = txn.filter(
    F.col("transaction_date") >= F.date_sub(F.current_date(), 90)
).groupBy("customer_id").agg(
    F.avg("amount").alias("kpi_03_avg_amount_90d"),
    F.stddev("amount").alias("stddev_amount_90d")
)

# Amount deviation per transaction
amount_dev = recent_txn.join(amount_baseline, "customer_id", "left")
amount_dev = amount_dev.withColumn(
    "z_score",
    F.when(
        F.col("stddev_amount_90d") > 0,
        (F.col("amount") - F.col("kpi_03_avg_amount_90d")) / F.col("stddev_amount_90d")
    ).otherwise(0)
)

amount_dev = amount_dev.withColumn(
    "kpi_04_amount_deviation_score",
    F.when(
        F.abs(F.col("z_score")) > config.z_score_threshold,
        F.least(F.lit(100), F.abs(F.col("z_score")) * 20)
    ).otherwise(0)
)

amount_dev = amount_dev.withColumn(
    "kpi_05_is_amount_outlier",
    F.col("kpi_04_amount_deviation_score") > 60
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Geographic Anomaly Scores (KPI 6-7)

# COMMAND ----------

# Historical merchant locations per customer
location_history = txn.filter(
    F.col("transaction_date") >= F.date_sub(F.current_date(), 90)
).groupBy("customer_id").agg(
    F.collect_set("merchant_location").alias("historical_locations")
)

# Current transaction location check
geo_anomaly = recent_txn.join(location_history, "customer_id", "left")
geo_anomaly = geo_anomaly.withColumn(
    "is_new_location",
    ~F.col("merchant_location").isin(
        F.when(F.col("historical_locations").isNull(), F.array()).otherwise(F.col("historical_locations"))
    )
)

geo_anomaly = geo_anomaly.withColumn(
    "kpi_06_geographic_anomaly_score",
    F.when(F.col("is_new_location"), 40).otherwise(0)
)

geo_anomaly = geo_anomaly.withColumn(
    "kpi_07_is_geographic_anomaly",
    F.col("kpi_06_geographic_anomaly_score") > 20
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Merchant Category Anomaly (KPI 8)

# COMMAND ----------

# Historical categories per customer
category_history = txn.filter(
    F.col("transaction_date") >= F.date_sub(F.current_date(), 90)
).groupBy("customer_id").agg(
    F.collect_set("merchant_category").alias("historical_categories")
)

cat_anomaly = recent_txn.join(category_history, "customer_id", "left")
cat_anomaly = cat_anomaly.withColumn(
    "is_new_category",
    ~F.col("merchant_category").isin(
        F.when(F.col("historical_categories").isNull(), F.array()).otherwise(F.col("historical_categories"))
    )
)

cat_anomaly = cat_anomaly.withColumn(
    "kpi_08_merchant_category_anomaly_score",
    F.when(F.col("is_new_category"), 30).otherwise(0)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Composite Fraud Score (KPI 9)

# COMMAND ----------

# Combine all scores
fraud_score = recent_txn \
    .join(velocity_24h.select("customer_id", "account_id", "txn_day", "kpi_02_velocity_score"), 
          ["customer_id", "account_id"], "left") \
    .join(amount_dev.select("transaction_id", "kpi_03_avg_amount_90d", "kpi_04_amount_deviation_score"),
          "transaction_id", "left") \
    .join(geo_anomaly.select("transaction_id", "kpi_06_geographic_anomaly_score"),
          "transaction_id", "left") \
    .join(cat_anomaly.select("transaction_id", "kpi_08_merchant_category_anomaly_score"),
          "transaction_id", "left")

# Fill nulls
fraud_score = fraud_score.withColumn("kpi_02_velocity_score", F.coalesce(F.col("kpi_02_velocity_score"), F.lit(0)))
fraud_score = fraud_score.withColumn("kpi_04_amount_deviation_score", F.coalesce(F.col("kpi_04_amount_deviation_score"), F.lit(0)))
fraud_score = fraud_score.withColumn("kpi_06_geographic_anomaly_score", F.coalesce(F.col("kpi_06_geographic_anomaly_score"), F.lit(0)))
fraud_score = fraud_score.withColumn("kpi_08_merchant_category_anomaly_score", F.coalesce(F.col("kpi_08_merchant_category_anomaly_score"), F.lit(0)))

# Composite fraud probability (0-1)
fraud_score = fraud_score.withColumn(
    "kpi_09_fraud_probability",
    (
        F.col("kpi_02_velocity_score") * 0.3 +
        F.col("kpi_04_amount_deviation_score") * 0.3 +
        F.col("kpi_06_geographic_anomaly_score") * 0.2 +
        F.col("kpi_08_merchant_category_anomaly_score") * 0.2
    ) / 100
)

# Fraud flag
fraud_score = fraud_score.withColumn(
    "fraud_flag",
    F.col("kpi_09_fraud_probability") > 0.6
)

fraud_score = fraud_score.withColumn(
    "fraud_alert_level",
    F.when(F.col("kpi_09_fraud_probability") > 0.6, "HIGH")
     .when(F.col("kpi_09_fraud_probability") > 0.4, "MEDIUM")
     .otherwise("LOW")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Final Columns & Write

# COMMAND ----------

# Select and organize columns
final_df = fraud_score.select(
    "transaction_id",
    "customer_id",
    "account_id",
    "amount",
    "transaction_date",
    "merchant_name",
    "merchant_category",
    "merchant_location",
    "kpi_01_transaction_count_24h",
    "kpi_02_velocity_score",
    "kpi_03_avg_amount_90d",
    "kpi_04_amount_deviation_score",
    "kpi_06_geographic_anomaly_score",
    "kpi_08_merchant_category_anomaly_score",
    "kpi_09_fraud_probability",
    "fraud_flag",
    "fraud_alert_level"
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

spark.sql(f"OPTIMIZE {config.target_table} ZORDER BY (customer_id, fraud_probability)")

final_count = spark.read.table(config.target_table).count()
fraud_count = spark.read.table(config.target_table).filter(F.col("fraud_flag")).count()

summary = {
    "table": config.target_table,
    "total_transactions": final_count,
    "fraud_flagged": fraud_count,
    "fraud_rate_pct": round(fraud_count / final_count * 100, 2) if final_count > 0 else 0,
    "kpis_delivered": 9,
    "status": "SUCCESS"
}

print("\n" + "=" * 70)
print("GOLD LAYER - Fraud Detection")
print("=" * 70)
print(json.dumps(summary, indent=2))
print("=" * 70)

dbutils.notebook.exit(json.dumps(summary))