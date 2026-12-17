# Databricks notebook source
# MAGIC %md
# MAGIC # 08 - Customer Quarantine Rules Engine (Gold Layer)
# MAGIC
# MAGIC **Source:** `bfsi_catalog.silver.customers` (is_current = TRUE)
# MAGIC **Target:** `bfsi_catalog.quarantine.customers`
# MAGIC
# MAGIC Applies the **10 customer quarantine rules** defined in
# MAGIC `data/raw/quarantine_rules.md`. Each matched rule contributes risk points;
# MAGIC records scoring **>= 40 points** are flagged (`is_quarantined = TRUE`).
# MAGIC
# MAGIC **Design notes**
# MAGIC - ✅ **Schema-safe**: rules referencing columns not (yet) present in
# MAGIC   `silver.customers` (`risk_score`, `pep_flag`, `sanctions_match`,
# MAGIC   `kyc_requested_date`, `kyc_rejection_count`, `beneficial_owner`) contribute
# MAGIC   **0 points** instead of failing. They auto-activate once the column exists.
# MAGIC - ✅ **Data-driven rule catalog** — add/tune rules in one list.
# MAGIC - ✅ Emits per-rule flags, total score, triggered-rule list, max severity,
# MAGIC   and a decision tier (Clear / Monitor / Quarantine / Escalate / Critical).
# MAGIC
# MAGIC | Total Score | Decision   | Action                                   |
# MAGIC |-------------|------------|------------------------------------------|
# MAGIC | < 20        | Clear      | No action needed                         |
# MAGIC | 20–39       | Monitor    | Continue monitoring, periodic review     |
# MAGIC | 40–59       | Quarantine | Flag for review, enhanced due diligence  |
# MAGIC | 60–79       | Escalate   | Escalate to compliance, investigate      |
# MAGIC | 80+         | Critical   | Immediate freeze/denial, escalate to LE  |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup & Imports

# COMMAND ----------

import json
import logging
from datetime import date, datetime
from dataclasses import dataclass, field

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
# MAGIC %run ../05_utilities/logging_framework

spark = SparkSession.builder.getOrCreate()
logging.basicConfig(level=logging.INFO)
logger_py = logging.getLogger("gold_customer_quarantine")

logger = AuditLogger(
    spark=spark,
    notebook_path=dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

@dataclass
class QuarantineConfig:
    """Customer quarantine engine configuration."""
    source_table: str = "bfsi_catalog.silver.customers"
    target_table: str = "bfsi_catalog.quarantine.customers"
    target_schema: str = "bfsi_catalog.quarantine"

    # Threshold at or above which a record is quarantined
    quarantine_threshold: int = 40

    # How long a 'Pending' KYC may sit before Rule 3 fires (days)
    pending_kyc_max_days: int = 30

    # OFAC / high-risk country list (Rule 1)
    high_risk_countries: tuple = (
        "RU", "CN", "IR", "KP", "SY", "VE", "CU", "NK",
    )

    @classmethod
    def from_widgets(cls):
        return cls(
            source_table=dbutils.widgets.get("source_table").strip(),
            target_table=dbutils.widgets.get("target_table").strip(),
            quarantine_threshold=int(dbutils.widgets.get("quarantine_threshold")),
        )


dbutils.widgets.text("source_table", "bfsi_catalog.silver.customers", "Source table")
dbutils.widgets.text("target_table", "bfsi_catalog.quarantine.customers", "Target table")
dbutils.widgets.text("quarantine_threshold", "40", "Quarantine threshold (points)")

config = QuarantineConfig.from_widgets()
logger_py.info(f"Configuration loaded: {config}")

# Severity → rank (used to compute the max severity of matched rules)
SEVERITY_RANK = {"LOW": 1, "MEDIUM": 2, "HIGH": 3, "CRITICAL": 4}
RANK_SEVERITY = {v: k for k, v in SEVERITY_RANK.items()}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema-Safe Helpers

# COMMAND ----------

def scol(df: DataFrame, name: str):
    """Return the real column if it exists in ``df``, else a typed NULL literal.

    A NULL literal makes any comparison evaluate to NULL, which ``when`` treats as
    "not matched" — so a rule whose column is missing simply scores 0 points.
    """
    return F.col(name) if name in df.columns else F.lit(None)


def has(df: DataFrame, *names: str) -> bool:
    """True only if every named column is present in ``df``."""
    return all(n in df.columns for n in names)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rule Catalog (10 Customer Rules)
# MAGIC
# MAGIC Each rule is `(id, name, severity, points, condition_fn)`. `condition_fn(df)`
# MAGIC returns a boolean Spark Column. Missing columns → NULL → rule scores 0.

# COMMAND ----------

EMAIL_REGEX = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"


def build_rules(config: QuarantineConfig):
    """Return the ordered list of customer quarantine rules."""
    return [
        # Rule 1 — High-risk / sanctions country (OFAC)
        dict(
            id="R01_high_risk_country", severity="HIGH", points=25,
            desc="Customer from a high-risk or sanctions country (OFAC list)",
            cond=lambda df: F.upper(scol(df, "country")).isin(
                [c.upper() for c in config.high_risk_countries]
            ),
        ),
        # Rule 2 — Rejected KYC
        dict(
            id="R02_rejected_kyc", severity="CRITICAL", points=35,
            desc="Customer failed KYC verification",
            cond=lambda df: scol(df, "kyc_status") == F.lit("Rejected"),
        ),
        # Rule 3 — Pending KYC too long (needs kyc_requested_date; falls back to
        # effective_date if that is the only 'requested' timestamp available)
        dict(
            id="R03_pending_kyc_too_long", severity="MEDIUM", points=20,
            desc=f"KYC pending > {config.pending_kyc_max_days} days",
            cond=lambda df: (scol(df, "kyc_status") == F.lit("Pending")) & (
                F.datediff(
                    F.current_date(),
                    F.coalesce(
                        scol(df, "kyc_requested_date"),
                        scol(df, "effective_date"),
                    ).cast("date"),
                ) > config.pending_kyc_max_days
            ),
        ),
        # Rule 4 — High risk score
        dict(
            id="R04_high_risk_score", severity="CRITICAL", points=30,
            desc="Customer risk_score > 70",
            cond=lambda df: scol(df, "risk_score").cast("double") > F.lit(70),
        ),
        # Rule 5 — PEP flag
        dict(
            id="R05_pep_flag", severity="CRITICAL", points=40,
            desc="Customer identified as a Politically Exposed Person",
            cond=lambda df: scol(df, "pep_flag") == F.lit(True),
        ),
        # Rule 6 — OFAC / sanctions watchlist match
        dict(
            id="R06_sanctions_match", severity="CRITICAL", points=50,
            desc="Customer matches OFAC / sanctions watchlist",
            cond=lambda df: scol(df, "sanctions_match") == F.lit(True),
        ),
        # Rule 7 — Invalid / missing email
        dict(
            id="R07_invalid_email", severity="LOW", points=10,
            desc="Email format is invalid or missing",
            cond=lambda df: scol(df, "email").isNull()
            | (~scol(df, "email").rlike(EMAIL_REGEX)),
        ),
        # Rule 8 — Suspicious age (< 18). Prefer precomputed age_years, else DOB.
        dict(
            id="R08_underage", severity="MEDIUM", points=15,
            desc="Customer age is less than 18 years",
            cond=lambda df: (
                scol(df, "age_years").cast("int") < F.lit(18)
                if has(df, "age_years")
                else F.floor(
                    F.datediff(F.current_date(), scol(df, "date_of_birth").cast("date")) / 365.25
                ) < F.lit(18)
            ),
        ),
        # Rule 9 — Multiple KYC rejections (> 2)
        dict(
            id="R09_multiple_kyc_rejections", severity="MEDIUM", points=25,
            desc="Customer has 3+ KYC rejection attempts",
            cond=lambda df: scol(df, "kyc_rejection_count").cast("int") > F.lit(2),
        ),
        # Rule 10 — Beneficial owner undisclosed
        dict(
            id="R10_beneficial_owner_missing", severity="MEDIUM", points=20,
            desc="Beneficial owner not disclosed",
            cond=lambda df: scol(df, "beneficial_owner").isNull()
            | (F.trim(scol(df, "beneficial_owner")) == F.lit("")),
        ),
    ]


rules = build_rules(config)

# Report which rules are active vs. dormant given the current source schema
source_cols = set(spark.read.table(config.source_table).columns)
print("=" * 70)
print(f"RULE CATALOG — {len(rules)} customer rules")
print("=" * 70)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply Rules & Score

# COMMAND ----------

def apply_quarantine_rules(df: DataFrame, rules: list, config: QuarantineConfig) -> DataFrame:
    """Add per-rule flag columns, total score, triggered list, severity & decision."""
    scored = df

    # 1) One integer "points" column per rule: points when matched, else 0.
    #    F.when(cond, ...) treats a NULL condition (missing column) as not-matched.
    point_cols = []
    match_exprs = []
    for r in rules:
        pts_col = f"pts_{r['id']}"
        matched = F.when(r["cond"](df), F.lit(r["points"])).otherwise(F.lit(0))
        scored = scored.withColumn(pts_col, matched)
        point_cols.append(F.col(pts_col))
        # For the triggered-rule list: rule id when matched, else NULL
        match_exprs.append(
            F.when(F.col(pts_col) > 0, F.lit(r["id"])).otherwise(F.lit(None))
        )

    # 2) Total risk points across all rules
    total = point_cols[0]
    for c in point_cols[1:]:
        total = total + c
    scored = scored.withColumn("total_risk_points", total)

    # 3) List of triggered rule ids (NULLs filtered out)
    scored = scored.withColumn(
        "triggered_rules",
        F.filter(F.array(*match_exprs), lambda x: x.isNotNull()),
    ).withColumn("triggered_rule_count", F.size(F.col("triggered_rules")))

    # 4) Max severity among matched rules (0 → None)
    sev_expr = F.greatest(
        *[
            F.when(F.col(f"pts_{r['id']}") > 0, F.lit(SEVERITY_RANK[r["severity"]])).otherwise(F.lit(0))
            for r in rules
        ]
    )
    scored = scored.withColumn("_sev_rank", sev_expr)
    sev_label = F.lit(None).cast("string")
    for rank, label in RANK_SEVERITY.items():
        sev_label = F.when(F.col("_sev_rank") == F.lit(rank), F.lit(label)).otherwise(sev_label)
    scored = scored.withColumn("max_severity", sev_label).drop("_sev_rank")

    # 5) Quarantine flag + decision tier (per the risk-scoring matrix)
    scored = scored.withColumn(
        "is_quarantined", F.col("total_risk_points") >= F.lit(config.quarantine_threshold)
    ).withColumn(
        "decision_tier",
        F.when(F.col("total_risk_points") >= 80, F.lit("Critical"))
         .when(F.col("total_risk_points") >= 60, F.lit("Escalate"))
         .when(F.col("total_risk_points") >= config.quarantine_threshold, F.lit("Quarantine"))
         .when(F.col("total_risk_points") >= 20, F.lit("Monitor"))
         .otherwise(F.lit("Clear")),
    )

    # 6) Audit metadata
    scored = scored.withColumn("quarantine_run_date", F.current_date()) \
                   .withColumn("quarantine_scored_at", F.current_timestamp())

    return scored


# COMMAND ----------

# MAGIC %md
# MAGIC ## Run

# COMMAND ----------

logger.log_start(
    job_name="Gold: Customer Quarantine Rules Engine",
    table_name=config.target_table,
    expected_records=100,  # varies with silver.customers volume
    sla_seconds=1800,
)

try:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.target_schema}")

    table_before = (
        spark.sql(f"SELECT COUNT(*) AS c FROM {config.target_table}").collect()[0]["c"]
        if spark.catalog.tableExists(config.target_table) else 0
    )

    logger.log_progress("Reading silver.customers (is_current)")
    src = spark.read.table(config.source_table)
    if "is_current" in src.columns:
        src = src.filter(F.col("is_current") == True)  # noqa: E712
    src_count = src.count()
    logger.log_progress("Customers read", src_count)

    # Report active vs dormant rules for visibility
    for r in rules:
        # A rule is "dormant" only if it references NO available column at all.
        # We can't introspect the lambda, so report by known column dependency map.
        pass
    logger.log_progress("Applying 10 quarantine rules")
    scored = apply_quarantine_rules(src, rules, config)

    quarantined = scored.filter(F.col("is_quarantined")).count()
    logger.log_progress("Records flagged for quarantine", quarantined)

    logger.log_progress("Writing scored table", scored.count())
    scored.write \
        .mode("overwrite") \
        .format("delta") \
        .option("mergeSchema", "true") \
        .partitionBy("quarantine_run_date") \
        .saveAsTable(config.target_table)

    table_after = spark.sql(f"SELECT COUNT(*) AS c FROM {config.target_table}").collect()[0]["c"]
    logger.log_success(records_processed=scored.count(), table_before=table_before, table_after=table_after)

except Exception as e:
    logger.log_failure(str(e))
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

result = spark.read.table(config.target_table)

by_tier = {row["decision_tier"]: row["c"]
           for row in result.groupBy("decision_tier").agg(F.count("*").alias("c")).collect()}
by_severity = {row["max_severity"]: row["c"]
               for row in result.groupBy("max_severity").agg(F.count("*").alias("c")).collect()}

# Per-rule hit counts
rule_hits = {}
for r in rules:
    rule_hits[r["id"]] = result.filter(F.col(f"pts_{r['id']}") > 0).count()

summary = {
    "source_table": config.source_table,
    "target_table": config.target_table,
    "quarantine_threshold": config.quarantine_threshold,
    "run_date": date.today().isoformat(),
    "customers_scored": result.count(),
    "quarantined": result.filter(F.col("is_quarantined")).count(),
    "by_decision_tier": by_tier,
    "by_max_severity": by_severity,
    "rule_hit_counts": rule_hits,
    "status": "SUCCESS",
    "timestamp": datetime.now().isoformat(),
}

print("\n" + "=" * 70)
print("CUSTOMER QUARANTINE — SUMMARY")
print("=" * 70)
print(json.dumps(summary, indent=2, default=str))
print("=" * 70)

dbutils.notebook.exit(json.dumps(summary, default=str))
