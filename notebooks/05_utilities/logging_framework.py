# Databricks notebook source
# MAGIC %md
# MAGIC # Logging Framework
# MAGIC
# MAGIC Creates the audit table `bfsi_catalog.audit.pipeline_logs` and provides the
# MAGIC `AuditLogger` helper used by ingestion / transformation notebooks to record
# MAGIC pipeline execution, SLA compliance, and failures.
# MAGIC
# MAGIC **Usage:**
# MAGIC ```python
# MAGIC # %run ../05_utilities/logging_framework
# MAGIC logger = AuditLogger(spark, notebook_path="/02_bronze/01_ingest_customers")
# MAGIC logger.log_start("bronze_ingest_customers", "bronze.raw_customers",
# MAGIC                  expected_records=100_000, sla_seconds=300)
# MAGIC try:
# MAGIC     ...
# MAGIC     logger.log_progress("Read source", count=98_500)
# MAGIC     logger.log_success(records_processed=98_500, table_before=0, table_after=98_500)
# MAGIC except Exception as exc:
# MAGIC     logger.log_failure(str(exc))
# MAGIC     raise
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Imports & Constants

# COMMAND ----------

import uuid
from datetime import datetime

from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, LongType, TimestampType, DoubleType,
)

AUDIT_TABLE = "bfsi_catalog.audit.pipeline_logs"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Audit Table Schema & Creation

# COMMAND ----------

# Define schema
audit_schema = StructType([
    StructField("audit_id", StringType(), True),
    StructField("job_name", StringType(), True),
    StructField("notebook_path", StringType(), True),
    StructField("start_time", TimestampType(), True),
    StructField("end_time", TimestampType(), True),
    StructField("duration_seconds", DoubleType(), True),
    StructField("status", StringType(), True),  # SUCCESS, FAILED, TIMEOUT
    StructField("records_processed", LongType(), True),
    StructField("records_expected", LongType(), True),
    StructField("error_message", StringType(), True),
    StructField("warning_message", StringType(), True),
    StructField("sla_threshold_seconds", LongType(), True),
    StructField("sla_met", StringType(), True),  # YES, NO
    StructField("table_name", StringType(), True),  # Which table was processed
    StructField("row_count_before", LongType(), True),
    StructField("row_count_after", LongType(), True),
    StructField("cluster_id", StringType(), True),
    StructField("worker_nodes", IntegerType(), True),
    StructField("memory_used_gb", DoubleType(), True),
    StructField("run_id", StringType(), True),
    StructField("timestamp", TimestampType(), True),
])

# Create the audit table if it does not already exist (idempotent — does NOT
# overwrite existing history).
spark.sql("CREATE SCHEMA IF NOT EXISTS bfsi_catalog.audit")

if not spark.catalog.tableExists(AUDIT_TABLE):
    empty_df = spark.createDataFrame([], audit_schema)
    empty_df.write \
        .mode("overwrite") \
        .option("mergeSchema", "true") \
        .format("delta") \
        .saveAsTable(AUDIT_TABLE)
    print(f"✅ Audit table created: {AUDIT_TABLE}")
else:
    print(f"ℹ️  Audit table already exists: {AUDIT_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## AuditLogger

# COMMAND ----------

class AuditLogger:
    """Helper class to log pipeline execution to the audit table."""

    def __init__(self, spark, notebook_path, dbutils=None):
        self.spark = spark
        self.notebook_path = notebook_path
        self.audit_table = AUDIT_TABLE
        self.audit_id = str(uuid.uuid4())
        self.start_time = datetime.now()

        # Fall back to the notebook global when a dbutils handle is not passed in.
        if dbutils is None:
            dbutils = globals().get("dbutils")
        self.dbutils = dbutils

        # Runtime metadata is captured once, defensively.
        self.cluster_id = self._safe_conf("spark.databricks.clusterUsageTags.clusterId")
        self.run_id = self._get_run_id()
        self.worker_nodes = self._get_worker_nodes()

        # Populated by log_start()
        self.job_name = None
        self.table_name = None
        self.expected_records = None
        self.sla_seconds = None

    # ------------------------------------------------------------------ helpers

    def _safe_conf(self, key, default=None):
        """Read a Spark conf value, returning ``default`` if it is unavailable."""
        try:
            return self.spark.conf.get(key)
        except Exception:
            return default

    def _get_run_id(self):
        """Best-effort Databricks run id from the notebook context."""
        if self.dbutils is None:
            return None
        try:
            ctx = self.dbutils.notebook.entry_point.getDbutils().notebook().getContext()
            run_id = ctx.currentRunId()
            # currentRunId() returns a Scala Option-like object; fall back to tags.
            if run_id is not None and hasattr(run_id, "toString"):
                return run_id.toString()
            return ctx.tags().get("jobRunId").get()
        except Exception:
            return None

    def _get_worker_nodes(self):
        """Best-effort executor (worker) count; None if it cannot be determined."""
        try:
            # getExecutorMemoryStatus includes the driver, so subtract 1.
            status = self.spark._jsc.sc().getExecutorMemoryStatus()
            count = status.size() - 1
            return count if count >= 0 else None
        except Exception:
            return None

    def _get_memory_used_gb(self):
        """Best-effort total executor memory in GB; None if unavailable."""
        try:
            status = self.spark._jsc.sc().getExecutorMemoryStatus()
            # Values are (maxMem, remainingMem) tuples in bytes, keyed by host.
            total_bytes = sum(v._1() for v in status.values())
            return round(total_bytes / (1024 ** 3), 2)
        except Exception:
            return None

    def _row_tuple(self, row):
        """Order a row dict to match ``audit_schema`` for a schema-safe write."""
        return tuple(row.get(field.name) for field in audit_schema.fields)

    def _write_audit(self, row):
        """Append a single audit row. Never raises — logging must not break jobs."""
        try:
            audit_df = self.spark.createDataFrame([self._row_tuple(row)], schema=audit_schema)
            audit_df.write \
                .mode("append") \
                .format("delta") \
                .saveAsTable(self.audit_table)
        except Exception as exc:
            print(f"⚠️  Could not write audit log: {exc}")

    # -------------------------------------------------------------------- logging

    def log_start(self, job_name, table_name, expected_records, sla_seconds):
        """Log pipeline start."""
        self.job_name = job_name
        self.table_name = table_name
        self.expected_records = expected_records
        self.sla_seconds = sla_seconds

        print(f"""
        🚀 START: {job_name}
        ├─ Audit ID: {self.audit_id}
        ├─ Table: {table_name}
        ├─ Expected: {expected_records:,} records
        ├─ SLA: {sla_seconds} seconds
        └─ Time: {self.start_time}
        """)

    def log_progress(self, step, count=None):
        """Log a progress checkpoint."""
        elapsed = (datetime.now() - self.start_time).total_seconds()
        suffix = f" | {count:,} records" if count is not None else ""
        print(f"⏱️  [{elapsed:.0f}s] {step}{suffix}")

    def log_success(self, records_processed, table_before, table_after):
        """Log successful completion and write the audit row."""
        end_time = datetime.now()
        duration = (end_time - self.start_time).total_seconds()

        sla_met = "YES" if duration <= self.sla_seconds else "NO"
        sla_status = "✅" if sla_met == "YES" else "⚠️"

        print(f"""
        {sla_status} SUCCESS: {self.job_name}
        ├─ Duration: {duration:.1f}s (SLA: {self.sla_seconds}s)
        ├─ Records: {records_processed:,}
        ├─ Before: {table_before:,} → After: {table_after:,}
        └─ Status: SLA {'MET ✅' if sla_met == 'YES' else 'BREACHED ⚠️'}
        """)

        self._write_audit({
            "audit_id": self.audit_id,
            "job_name": self.job_name,
            "notebook_path": self.notebook_path,
            "start_time": self.start_time,
            "end_time": end_time,
            "duration_seconds": duration,
            "status": "SUCCESS",
            "records_processed": records_processed,
            "records_expected": self.expected_records,
            "error_message": None,
            "warning_message": None,
            "sla_threshold_seconds": self.sla_seconds,
            "sla_met": sla_met,
            "table_name": self.table_name,
            "row_count_before": table_before,
            "row_count_after": table_after,
            "cluster_id": self.cluster_id,
            "worker_nodes": self.worker_nodes,
            "memory_used_gb": self._get_memory_used_gb(),
            "run_id": self.run_id,
            "timestamp": end_time,
        })

    def log_failure(self, error_message, records_processed=0):
        """Log a failure and write the audit row."""
        end_time = datetime.now()
        duration = (end_time - self.start_time).total_seconds()

        print(f"""
        ❌ FAILED: {self.job_name}
        ├─ Duration: {duration:.1f}s
        ├─ Error: {error_message}
        └─ Records processed: {records_processed:,}
        """)

        self._write_audit({
            "audit_id": self.audit_id,
            "job_name": self.job_name,
            "notebook_path": self.notebook_path,
            "start_time": self.start_time,
            "end_time": end_time,
            "duration_seconds": duration,
            "status": "FAILED",
            "records_processed": records_processed,
            "records_expected": self.expected_records,
            "error_message": error_message,
            "warning_message": None,
            "sla_threshold_seconds": self.sla_seconds,
            "sla_met": "NO",
            "table_name": self.table_name,
            "row_count_before": None,
            "row_count_after": None,
            "cluster_id": self.cluster_id,
            "worker_nodes": self.worker_nodes,
            "memory_used_gb": self._get_memory_used_gb(),
            "run_id": self.run_id,
            "timestamp": end_time,
        })


# # At the TOP of notebook
# from utilities.audit_logger import AuditLogger

# # Initialize logger
# logger = AuditLogger(
#     spark=spark,
#     notebook_path=dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
# )

# # Log start
# logger.log_start(
#     job_name="Ingest Customers",
#     table_name="raw_customers",
#     expected_records=100,
#     sla_seconds=1800  # 30 minutes
# )

# try:
#     # YOUR EXISTING CODE
#     logger.log_progress("Reading CSV files")
#     df = spark.read.csv("data/raw/customers/", header=True)
    
#     logger.log_progress("Adding metadata columns", df.count())
#     df = df.withColumn("load_timestamp", current_timestamp())
    
#     logger.log_progress("Validating data", df.count())
#     # Validation code...
    
#     logger.log_progress("Writing to Delta", df.count())
#     before_count = spark.sql("SELECT COUNT(*) FROM bfsi_catalog.bronze.raw_customers").collect()[0][0]
    
#     df.write.mode("append").format("delta").saveAsTable("bfsi_catalog.bronze.raw_customers")
    
#     after_count = spark.sql("SELECT COUNT(*) FROM bfsi_catalog.bronze.raw_customers").collect()[0][0]
    
#     logger.log_success(
#         records_processed=df.count(),
#         table_before=before_count,
#         table_after=after_count
#     )
    
# except Exception as e:
#     logger.log_failure(str(e))
#     raise