# BFSI Databricks Medallion Architecture

A production-ready Banking, Financial Services, and Insurance (BFSI) data platform built on Databricks using the **Medallion Architecture** pattern with **Bronze → Silver → Gold** layers.

---

## 📋 Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Project Structure](#project-structure)
4. [Data Layers](#data-layers)
5. [File Patterns & Ingestion](#file-patterns--ingestion)
6. [Setup & Installation](#setup--installation)
7. [Running the Pipeline](#running-the-pipeline)
8. [Quality Metrics](#quality-metrics)
9. [Monitoring & Logging](#monitoring--logging)
10. [Edge Cases & Error Handling](#edge-cases--error-handling)

---

## Overview

This project implements a **Medallion Architecture** (also called "multi-hop") for a BFSI data platform that ingests raw data from multiple sources and progressively transforms it into business-ready analytics tables.

### Key Features

✅ **Separation of Concerns**: Bronze (raw), Silver (clean), Gold (analytics)
✅ **No Duplicate Validation**: All business rules in Silver layer only
✅ **Quarantine Tables**: Invalid records tracked with audit metadata
✅ **Parallel Execution**: 7 entities processed concurrently per layer
✅ **SCD Type 2 Tracking**: Slowly changing dimensions for customer data
✅ **111 KPIs**: Comprehensive business metrics across all dimensions
✅ **Audit Logging**: Centralized AuditLogger for compliance
✅ **Date-Aware File Reading**: Handles `entity_YYYYMMDD.csv` file patterns

---

## Architecture

### High-Level Data Flow

```
Raw Data Sources (7 entities)
        ↓
┌─────────────────────────────────────────────┐
│  🟡 BRONZE LAYER (Immutable Archive)        │
│  ✓ Read raw data (CSV/JSON/Parquet)         │
│  ✓ Detect format automatically              │
│  ✓ Add metadata (timestamp, source)         │
│  ✓ Schema validation only                   │
│  ✓ Write to bronze.raw_* (partitioned)      │
└─────────────────────────────────────────────┘
        ↓
┌─────────────────────────────────────────────┐
│  🔵 SILVER LAYER (Clean & Validated)        │
│  ✓ Clean data (nulls, duplicates)           │
│  ✓ Business rule validation (ALL rules)     │
│  ✓ Separate valid/invalid records           │
│  ✓ Transform & compute intermediate KPIs    │
│  ✓ Write to silver.* (valid data)           │
│  ✓ Write to silver.QUARANTINE.* (invalid)   │
└─────────────────────────────────────────────┘
        ↓
┌─────────────────────────────────────────────┐
│  💜 GOLD LAYER (Analytics Ready)            │
│  ✓ Aggregate data across entities           │
│  ✓ Calculate 111 KPIs (business metrics)    │
│  ✓ Create dimensional models                │
│  ✓ Generate executive dashboards            │
│  ✓ Write to gold.* tables                   │
└─────────────────────────────────────────────┘
        ↓
    Executive Dashboard & BI Tools
```

### Parallel Execution Pattern

All 7 entities run **concurrently** within each layer:

```
Bronze Layer (12 min max):
  ├─ 01. Ingest Customers    ↘
  ├─ 02. Ingest Accounts      ├─→ [Sync] → Continue to Silver
  ├─ 03. Ingest Transactions  │
  ├─ 04. Ingest Policies      ├─→
  ├─ 05. Ingest Claims        │
  ├─ 06. Ingest Providers     │
  └─ 07. Ingest Events       ↗

Silver Layer (20 min max):
  ├─ Transform Customers      ↘
  ├─ Transform Accounts       ├─→ [Sync] → Split Valid/Quarantine → Gold
  ├─ Transform Transactions   │
  ├─ Transform Policies       ├─→
  ├─ Transform Claims         │
  ├─ Transform Providers      │
  └─ Transform Events        ↗

Gold Layer (15 min max):
  ├─ Customer 360 Master      ↘
  ├─ Account Health Metrics   ├─→ [Sync] → Dashboard/Export
  ├─ Policy Analytics         │
  ├─ Fraud Detection Scores   ├─→
  ├─ Claims Analysis          │
  ├─ Compliance Metrics       │
  └─ Customer Segmentation   ↗

⏱️ Total Runtime: ~47 minutes (vs. ~56 minutes sequential)
```

---

## Project Structure

```
bfsi-databricks-project/
├── README.md                                    # This file
├── medallion_architecture.mmd                   # Mermaid diagram
├── uml_clean.uml                               # PlantUML diagram
│
├── notebooks/
│   ├── 01_bronze/                              # Raw data ingestion (IMMUTABLE)
│   │   ├── 01_ingest_customers_refactored.py
│   │   ├── 02_ingest_accounts_refactored.py
│   │   ├── 03_ingest_transactions_refactored.py
│   │   ├── 04_ingest_policies_refactored.py
│   │   ├── 05_ingest_claims_refactored.py
│   │   ├── 06_ingest_providers_refactored.py
│   │   └── 07_ingest_events_refactored.py
│   │
│   ├── 03_silver/                              # Clean & validate (ALL business rules)
│   │   ├── 01_transform_customers_refactored.py
│   │   ├── 02_transform_accounts_refactored.py
│   │   ├── 03_transform_transactions_refactored.py
│   │   ├── 04_transform_policies_refactored.py
│   │   ├── 05_transform_claims_refactored.py
│   │   ├── 06_transform_providers_refactored.py
│   │   └── 07_transform_events_refactored.py
│   │
│   └── 05_gold/                                # Analytics & KPIs (111 total)
│       ├── 01_customer_360.py                  # 25 KPIs
│       ├── 02_fraud_detection.py               # 16 KPIs
│       ├── 03_claims_risk_analysis.py          # 12 KPIs
│       ├── 04_compliance_reporting.py          # 15 KPIs
│       ├── 05_data_quality_metrics.py          # (quality tracking)
│       ├── 06_account_health.py                # 15 KPIs
│       ├── 07_policy_analytics.py              # 18 KPIs
│       └── 08_customer_segmentation.py         # 20 KPIs
│
├── notebooks/05_utilities/
│   ├── logging_framework.py                    # Centralized AuditLogger
│   └── shared_functions.py                     # Utility functions (if needed)
│
├── config/
│   ├── bronze_config.yaml                      # Bronze layer config
│   ├── silver_config.yaml                      # Silver layer config
│   └── gold_config.yaml                        # Gold layer config
│
├── tests/
│   ├── test_bronze_schemas.py
│   ├── test_silver_validation.py
│   └── test_gold_kpis.py
│
└── camunda/
    ├── medallion_architecture.bpmn             # BPMN process definition
    └── PROCESS_FLOW_REFERENCE.md              # Camunda orchestration guide
```

---

## Data Layers

### 🟡 BRONZE LAYER: Raw Data Archive

**Purpose**: Immutable store of raw data exactly as received from sources

**Responsibilities**:
- Read data from source systems (CSV, JSON, Parquet)
- Auto-detect file format
- Add ingestion metadata
- Validate schema only
- Write to Delta tables (partitioned by `load_date`)

**Key Point**: ❌ NO business validation here. Bronze is a **raw archive**.

**Output Tables** (`bronze.raw_*`):
- `bronze.raw_customers` - 11 columns
- `bronze.raw_accounts` - 8 columns
- `bronze.raw_transactions` - 10 columns
- `bronze.raw_policies` - 8 columns
- `bronze.raw_claims` - 8 columns
- `bronze.raw_providers` - 5 columns
- `bronze.raw_events` - 6 columns

**Metadata Columns** (added to all):
```
load_timestamp        # When ingested
source_system         # Which system (e.g., "customer_api_v1")
source_file_format    # CSV/JSON/Parquet
load_date            # Partition column (YYYYMMDD)
```

---

### 🔵 SILVER LAYER: Clean & Validated Data

**Purpose**: Business-ready, fully validated data

**Responsibilities** (for EACH entity):
- **Clean**: Remove nulls, trim whitespace, handle encoding
- **Deduplicate**: Remove exact and fuzzy duplicates
- **Validate**: Apply ALL business rules (10-15 per entity)
- **Separate**: Valid records → `silver.*`, Invalid → `silver.QUARANTINE.*`
- **Transform**: Compute intermediate KPIs, business logic
- **Audit**: Log all quarantined records with reason codes

**Entity-Specific Logic**:

| Entity | Key Features | Rules | Output Tables |
|--------|--------------|-------|----------------|
| **Customers** | SCD Type 2 MERGE | 15 rules | `silver.customers`, `silver.QUARANTINE.customers` |
| **Accounts** | Dedup, foreign key | 12 rules | `silver.accounts`, `silver.QUARANTINE.accounts` |
| **Transactions** | Coalesce(100), HIGH VOLUME | 14 rules | `silver.transactions`, `silver.QUARANTINE.transactions` |
| **Policies** | Date range logic | 10 rules | `silver.policies`, `silver.QUARANTINE.policies` |
| **Claims** | JOIN with Policies | 10 rules | `silver.claims`, `silver.QUARANTINE.claims` |
| **Providers** | Reference table (no partition) | 6 rules | `silver.providers`, `silver.QUARANTINE.providers` |
| **Events** | APPEND-ONLY log | 8 rules | `silver.events`, `silver.QUARANTINE.events` |

**Quarantine Metadata** (invalid records):
```
quarantine_reason       # Which rule violated (e.g., "NEGATIVE_BALANCE")
quarantine_timestamp    # When flagged
quarantine_status       # "PENDING_REVIEW" | "REVIEWED" | "RESOLVED"
```

**Example: Customer Validation Rules**
```
1. customer_id: NOT NULL, matches pattern [A-Z0-9]{10}
2. first_name: NOT NULL, length 1-50
3. email: Valid email format (or NULL)
4. date_of_birth: Valid date, <= today, age >= 18
5. kyc_status: Must be in ('VERIFIED', 'PENDING', 'REJECTED')
... (15 total)
```

---

### 💜 GOLD LAYER: Analytics & KPIs

**Purpose**: Business intelligence, dashboards, executive reporting

**Contains**: 111 KPIs across 8 analytics tables

| Analytics Table | KPI Count | Focus |
|-----------------|-----------|-------|
| `gold.customer_360_master` | 25 | Lifecycle, financial, claims, risk, engagement |
| `gold.account_health_metrics` | 15 | Balance trends, activity, concentration |
| `gold.policy_analytics` | 18 | Coverage, claims frequency, risk scoring |
| `gold.fraud_detection_scores` | 16 | Velocity, amount, geographic, merchant anomalies |
| `gold.claims_analysis` | 12 | Funnel, processing time, financial, loss ratio |
| `gold.compliance_metrics` | 15 | KYC tracking, AML metrics, regulatory status |
| `gold.customer_segments` | 20 | Value, behavior, risk, opportunity segments |
| `gold.data_quality_metrics` | (tracked) | Quality pass rates, quarantine analysis |

**Example KPIs** (Customer 360):
```
Lifecycle Metrics:
  - customer_acquisition_date
  - account_count
  - product_count
  - relationship_duration_months

Financial Metrics:
  - total_balance
  - average_balance
  - ytd_transactions
  - average_transaction_amount

Risk Metrics:
  - fraud_risk_score
  - credit_risk_score
  - compliance_risk_score
  
... (25 total)
```

---

## File Patterns & Ingestion

### Date-Aware File Reading

Bronze layer supports flexible file patterns for dated CSV files:

**File Naming Convention**:
```
entity_YYYYMMDD.csv

Examples:
- customers_20260718.csv
- customers_20260718_v2.csv
- customers_202607180001.csv (with version suffixes)
```

**Reading Patterns**:

```python
# Pattern 1: Read all files (no date filter)
file_pattern = "customers_*.csv"
df = spark.read.csv("/data/raw/customers/customers_*.csv")

# Pattern 2: Read specific date
file_pattern = "customers_20260718*.csv"  # Handles _v2, _0001, etc.
df = spark.read.csv("/data/raw/customers/customers_20260718*.csv")

# Pattern 3: Via Databricks widget (production)
read_date = dbutils.widgets.get("read_date")  # e.g., "20260718"
if read_date:
    df = spark.read.csv(f"/data/raw/customers/customers_{read_date}*.csv")
else:
    df = spark.read.csv("/data/raw/customers/customers_*.csv")
```

**Implementation in Code**:

Each Bronze file has:
```python
@dataclass
class BronzeConfig:
    source_path: str = "/data/raw/customers/"
    read_date: str = ""  # Optional: YYYYMMDD format

    def get_file_pattern(self) -> str:
        """Generate date-aware file pattern"""
        entity = self.source_path.rstrip("/").split("/")[-1]  # 'customers'
        if self.read_date:
            return f"{entity}_{self.read_date}*.csv"
        else:
            return f"{entity}_*.csv"

# Usage:
file_pattern = config.get_file_pattern()
list_matching_files(config.source_path, file_pattern)
df = spark.read.csv(f"{config.source_path}{file_pattern}")
```

---

## Setup & Installation

### Prerequisites

- Databricks workspace (SQL, Python, Scala enabled)
- Delta Lake enabled
- Permissions to create schemas and tables
- Python 3.8+
- Spark 3.0+

### Cluster Configuration

**Recommended Cluster Settings**:
```yaml
Spark Version: 13.0+ LTS
Python Version: 3.9+
Driver: 16GB RAM, 4 cores
Workers: 2-4 nodes (16GB RAM, 4 cores each)
Auto-scaling: On (min 2, max 8)
Timeout: 2 hours
```

### Installation Steps

1. **Clone/upload project**:
   ```bash
   git clone <repo-url> /Workspace/Users/<user>/bfsi-databricks-project
   ```

2. **Create catalog and schema** (if needed):
   ```sql
   CREATE CATALOG IF NOT EXISTS bfsi_catalog;
   CREATE SCHEMA IF NOT EXISTS bfsi_catalog.bronze;
   CREATE SCHEMA IF NOT EXISTS bfsi_catalog.silver;
   CREATE SCHEMA IF NOT EXISTS bfsi_catalog.gold;
   CREATE SCHEMA IF NOT EXISTS bfsi_catalog.audit;
   ```

3. **Configure data paths**:
   - Update `/data/raw/` paths to match your source locations
   - Ensure raw data files are accessible

4. **Set up widgets** (for parameterized runs):
   ```python
   dbutils.widgets.text("environment", "dev", "Environment")
   dbutils.widgets.text("read_date", "", "Read date (YYYYMMDD)")
   ```

---

## Running the Pipeline

### Option 1: Run Individual Layers

```python
# Run Bronze layer (parallel execution)
%run /Workspace/Users/<user>/bfsi-databricks-project/notebooks/02_bronze/01_ingest_customers_refactored

# Run Silver layer
%run /Workspace/Users/<user>/bfsi-databricks-project/notebooks/03_silver/01_transform_customers_refactored

# Run Gold layer
%run /Workspace/Users/<user>/bfsi-databricks-project/notebooks/05_gold/01_customer_360
```

### Option 2: Scheduled Job (Databricks Jobs)

```yaml
name: "BFSI Medallion Pipeline Daily"
schedule: 
  cron: "0 2 * * *"  # 2 AM daily
tasks:
  - notebook_path: "/Workspace/Users/<user>/bfsi-databricks-project/notebooks/02_bronze/01_ingest_customers_refactored"
    parameters:
      read_date: "{{job.start_time | date('yyyyMMdd')}}"
  - notebook_path: "/Workspace/Users/<user>/bfsi-databricks-project/notebooks/02_bronze/02_ingest_accounts_refactored"
    depends_on: [task 1]
  # ... (continue for all tasks)
```

### Option 3: Camunda BPMN Orchestration

See `camunda/PROCESS_FLOW_REFERENCE.md` for external task worker setup and REST API calls.

---

## Quality Metrics

### Bronze Layer Metrics

```sql
SELECT 
  load_date,
  entity,
  COUNT(*) as records_ingested,
  COUNT(DISTINCT source_system) as systems_count,
  COUNT(DISTINCT source_file_format) as formats_count,
  MAX(load_timestamp) as last_load_time
FROM bronze.raw_customers
GROUP BY load_date, entity
ORDER BY load_date DESC;
```

### Silver Layer Metrics

```sql
SELECT 
  load_date,
  entity,
  COUNT(*) as total_records,
  COUNT(CASE WHEN is_valid THEN 1 END) as valid_records,
  COUNT(CASE WHEN NOT is_valid THEN 1 END) as quarantined_records,
  ROUND(100.0 * COUNT(CASE WHEN is_valid THEN 1 END) / COUNT(*), 2) as quality_pass_rate
FROM silver.customers
GROUP BY load_date, entity
ORDER BY load_date DESC;
```

### Quarantine Analysis

```sql
SELECT 
  quarantine_reason,
  COUNT(*) as count,
  ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) as pct
FROM silver.QUARANTINE.customers
WHERE DATE(quarantine_timestamp) = CURRENT_DATE()
GROUP BY quarantine_reason
ORDER BY count DESC;
```

### KPI Completeness

```sql
SELECT 
  load_date,
  COUNT(*) as gold_records,
  COUNT(DISTINCT customer_id) as unique_customers,
  ROUND(AVG(total_balance), 2) as avg_balance,
  MAX(fraud_risk_score) as max_fraud_score
FROM gold.customer_360_master
WHERE load_date = CURRENT_DATE()
GROUP BY load_date;
```

---

## Monitoring & Logging

### Centralized Audit Logger

All notebooks use `AuditLogger` from `logging_framework.py`:

```python
# MAGIC %run ../05_utilities/logging_framework

logger = AuditLogger(
    spark=spark,
    notebook_path=dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)

# Usage:
logger.info("Starting customer ingestion...")
logger.warning(f"⚠️ Found {len(files)} files for this date")
logger.error(f"❌ Validation failed: {reason}")
```

**Audit Table**: `bfsi_catalog.audit.pipeline_logs`

Tracks:
- Job start/end times
- Records processed
- Errors and warnings
- SLA compliance
- Execution duration

### Dashboard Queries

```sql
-- Pipeline Execution Timeline
SELECT 
  notebook_path,
  MAX(end_time - start_time) as duration_minutes,
  COUNT(*) as runs,
  SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) as successes,
  ROUND(100.0 * SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) / COUNT(*), 2) as success_rate
FROM bfsi_catalog.audit.pipeline_logs
WHERE DATE(start_time) >= CURRENT_DATE() - 30
GROUP BY notebook_path
ORDER BY duration_minutes DESC;
```

---

## Edge Cases & Error Handling

### 1. Multiple Files for Same Date

**Scenario**: Two files exist for yesterday (e.g., `customers_20260718.csv` and `customers_20260718_v2.csv`)

**Handling**:
```
✅ Solution: Use wildcard pattern customers_20260718*.csv
✅ Spark reads both files and concatenates them
✅ Logger warns: "⚠️ Found 2 matching files"
✅ Both files processed together
```

**Code**:
```python
file_pattern = config.get_file_pattern()  # "customers_20260718*.csv"
list_matching_files(config.source_path, file_pattern)  # Logs warning
df = spark.read.csv(f"{config.source_path}{file_pattern}")  # Read both
```

### 2. Missing File

**Scenario**: Expected file doesn't exist in source directory

**Handling**:
```
❌ Raises: FileNotFoundError("No files matching pattern: customers_20260718*.csv")
✅ Job fails safely with clear error message
✅ Audit log captures error
```

### 3. Format Ambiguity

**Scenario**: Directory contains both CSV and JSON files

**Handling**:
```python
def detect_format(path: str, explicit: str) -> str:
    if explicit in ("csv", "json", "parquet"):
        return explicit  # Use explicit if provided
    
    # Raise error if ambiguous
    if len(formats_found) > 1:
        raise ValueError(f"Ambiguous formats: {formats_found}")
```

**Solution**: Specify format via widget parameter `source_format: "csv"`

### 4. Duplicate Records in Multiple Files

**Scenario**: Same customer appears in both dated files

**Handling**:
```sql
-- Silver layer deduplication
WITH ranked AS (
  SELECT *,
    ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY load_timestamp DESC) as rn
  FROM raw_customers
)
SELECT * FROM ranked WHERE rn = 1;
```

### 5. Schema Mismatch

**Scenario**: CSV file is missing a required column

**Handling**:
```
❌ Spark read fails with schema validation error
✅ Caught in try/except block
✅ Logged to audit table with full error traceback
✅ Job exits with failure status
```

### 6. High-Volume Processing (Transactions)

**Scenario**: 10M+ transaction records per day

**Handling**:
```python
# Optimize partitioning in Bronze
enriched_df.coalesce(100).write \
    .format("delta") \
    .mode("append") \
    .partitionBy("load_date") \
    .saveAsTable("bronze.raw_transactions")
```

### 7. Slowly Changing Dimensions (Customers)

**Scenario**: Customer address changes, need historical tracking

**Handling**:
```sql
-- SCD Type 2 MERGE in Silver
MERGE INTO silver.customers t
USING updates s
ON t.customer_id = s.customer_id AND t.is_current = true
WHEN MATCHED AND t.address != s.address THEN
  UPDATE SET is_current = false, end_date = CURRENT_DATE()
WHEN NOT MATCHED THEN
  INSERT (customer_id, address, start_date, is_current, end_date) 
  VALUES (s.customer_id, s.address, CURRENT_DATE(), true, null);
```

### 8. Quarantine Reconciliation

**Scenario**: Invalid records need manual review before re-ingestion

**Handling**:
```sql
-- Review quarantine
SELECT 
  customer_id,
  quarantine_reason,
  quarantine_timestamp,
  COUNT(*) as count
FROM silver.QUARANTINE.customers
WHERE quarantine_status = 'PENDING_REVIEW'
GROUP BY customer_id, quarantine_reason, quarantine_timestamp
ORDER BY quarantine_timestamp DESC;

-- After fixing, re-ingest (update quarantine_status)
UPDATE silver.QUARANTINE.customers
SET quarantine_status = 'RESOLVED'
WHERE customer_id = '...' AND quarantine_timestamp = ...;
```

---

## Performance Tuning

### Partition Pruning

```python
# Queries with load_date filter are faster (partition pruning)
df = spark.sql("""
    SELECT * FROM silver.customers
    WHERE load_date = CURRENT_DATE()  # ✅ Fast - uses partition
""")
```

### Coalescing for High-Volume Tables

```python
# Transactions: ~50 million records/day
transactions_df.coalesce(100).write  # Reduce file count
    .format("delta")
    .mode("append")
    .partitionBy("load_date")
    .saveAsTable("bronze.raw_transactions")
```

### Reference Tables (No Partitioning)

```python
# Providers: ~1000 records, reference table
providers_df.write
    .format("delta")
    .mode("append")
    # ❌ No partitionBy for small reference tables
    .saveAsTable("bronze.raw_providers")
```

---

## Support & Troubleshooting

### Common Issues

| Issue | Cause | Solution |
|-------|-------|----------|
| `FileNotFoundError` | File doesn't exist | Check file path and date format |
| `Schema mismatch` | Column missing/renamed | Check source data schema |
| `Duplicate key violation` | Multiple records same key | Check dedup logic |
| `Job timeout` | Table too large | Increase cluster memory |
| `Quarantine rate high` | Bad data quality | Investigate source system |

### Debug Mode

```python
# Enable verbose logging
spark.conf.set("spark.sql.shuffle.partitions", "10")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")

# Test on small subset
test_df = spark.read.csv("/data/raw/customers/customers_20260718.csv", limit=100)
```

---

## License & Contact

For questions or issues, please contact the data engineering team.

**Version**: 2.0 (Medallion Architecture Complete)
**Last Updated**: July 18, 2026
**Status**: ✅ Production Ready
