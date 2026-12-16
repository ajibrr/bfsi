# Quick Reference - What Each Python File Does

## 01_SETUP/ - Run Once
| File | Main Purpose | Key Steps |
|------|--------------|-----------|
| 01_create_catalogs.py | Create catalog + schemas | Create bfsi_catalog → Create bronze/silver/gold schemas |
| 02_create_schemas.py | Configure schemas | Set paths, owners, permissions for each schema |
| 03_mount_storage.py | Mount cloud storage | Mount ADLS → Test connectivity → Create subdirectories |

---

## 02_BRONZE/ - Daily Ingestion (All Parallel)
| File | Main Purpose | Key Steps |
|------|--------------|-----------|
| 01_ingest_customers.py | Ingest customer data | Read CSV → Add metadata → Validate customer_id NOT NULL → Append |
| 02_ingest_accounts.py | Ingest account data | Read CSV → Add metadata → Validate account_id/customer_id/balance ≥ 0 → Append |
| 03_ingest_transactions.py | Ingest transactions (HIGH VOLUME) | Read CSV → Add metadata → Validate amount > 0 → Partition by load_date → Append |
| 04_ingest_policies.py | Ingest policy data | Read CSV → Add metadata → Validate policy_id/start_date/end_date → Append |
| 05_ingest_claims.py | Ingest claim data | Read CSV → Add metadata → Validate claim_id/amount → Append |
| 06_ingest_providers.py | Ingest provider reference | Read CSV → Add metadata → Validate provider_id/type → Append |
| 07_ingest_events.py | Ingest audit events | Read CSV → Add metadata → Validate event_id unique → Partition by date → Append |

**Bronze Pattern**: Source → Add load_timestamp + source_system + load_date → Validate → APPEND MODE (preserve history)

---

## 03_SILVER/ - Daily Transformation (Sequential after Bronze)
| File | Main Purpose | Key Steps |
|------|--------------|-----------|
| 01_transform_customers.py | Clean & dedupe customers | Read bronze → Trim/lowercase → Validate → Deduplicate → **SCD Type 2 MERGE** (close old, open new) → Z-ORDER by customer_id |
| 02_transform_accounts.py | Clean & validate accounts | Read bronze → Trim/convert → Deduplicate → Check FK to customers → Add account_age_days → OVERWRITE |
| 03_transform_transactions.py | Clean & partition transactions (HIGH VOLUME) | Read bronze → Parse dates → Deduplicate → Check FKs → Add date_key → **PARTITION by transaction_date (MONTHLY)** → Z-ORDER by customer_id, account_id |
| 04_transform_policies.py | Clean & partition policies | Read bronze → Parse dates → Deduplicate → Check FKs → Add is_active, days_active → **PARTITION by start_date (YEARLY)** → Z-ORDER |
| 05_transform_claims.py | Clean & aggregate claims | Read bronze → Parse dates → Deduplicate → Check FKs → **JOIN policies for premium** → Add claim_to_premium_ratio → **PARTITION by claim_date (MONTHLY)** → Z-ORDER |
| 06_transform_providers.py | Clean & denormalize providers | Read bronze → Deduplicate → **AGGREGATE claim counts/amounts from claims** → Add denormalized columns → OVERWRITE |
| 07_transform_events.py | Clean & partition events (IMMUTABLE LOG) | Read bronze → Parse timestamp → Deduplicate → Add event_date → **PARTITION by event_date (DAILY)** → APPEND or OVERWRITE |

**Silver Pattern**: Bronze → Clean/trim/convert → Deduplicate (keep latest) → Add computed columns → Validate FKs → **SCD Type 2 (customers only) or OVERWRITE**

---

## 04_GOLD/ - Daily Analytics (Sequential after Silver)
| File | Main Purpose | Key Steps |
|------|--------------|-----------|
| 01_customer_360.py | 360-degree customer view | Join all tables (customers + accounts + transactions + policies + claims) → Aggregate metrics → Calculate risk_score → Customer relationship value → OVERWRITE |
| 02_fraud_detection.py | Identify fraud transactions | Read transactions (30 days) → Calculate velocity_score (24h txn count) → Calculate amount_deviation_score (vs 90d avg) → geographic_anomaly_score → merchant_category_anomaly → Combine with weights → fraud_probability → fraud_flag if > 0.6 |
| 03_claims_risk_analysis.py | Risk-score claims | Join claims + policies + providers → Calculate claim_to_premium_ratio → high_claim_indicator → repeated_claim_indicator → provider claim count → Calculate risk_score (0-100) → Assign risk_level (Low/Medium/High/Critical) |
| 04_compliance_reporting.py | Generate SAR + risk summary | **Part A**: Find suspicious transactions → Create SAR records (by customer) → APPEND. **Part B**: Aggregate SARs + KYC status + violations → Calculate compliance_score → Snapshot OVERWRITE |
| 05_data_quality_metrics.py | Quality scoring framework | For each table: Calculate NULL %, duplicates %, data freshness, FK violations → quality_score = 100 - (null%*10 - dup%*20 - fk%*30) → Status (Pass/Warning/Fail) → APPEND to keep history |
| 06_cost_optimization.py | Compare optimization strategies | Run benchmark queries ON vs OFF partitioning/Z-ORDER → Compare storage + query time + cost → Recommend best strategy → APPEND to track decisions over time |
| 07_metadata_config.py | Self-documenting configuration | Create records for each source: name/type/target/load_type/schedule/SLA/owner → Track status/last_run/next_run → OVERWRITE current configuration |

**Gold Pattern**: Join silver tables → Aggregate + calculate metrics → Apply business logic → OVERWRITE (fresh daily)

---

## 05_UTILITIES/ - Support Functions (Called by other notebooks)
| File | Main Purpose | Functions to Create |
|------|--------------|-------------------|
| quality_framework.py | Reusable quality checks | validate_not_null() → validate_unique() → validate_range() → validate_format() → validate_referential_integrity() → generate_quality_report() |
| logging_framework.py | Centralized logging | log_start() → log_progress() → log_success() → log_error() → create_audit_record() |
| reconciliation.py | Layer reconciliation | reconcile_bronze_to_silver() → reconcile_silver_to_gold() → check_referential_integrity() → generate_reconciliation_report() |
| data_validation.py | Business rule validation | validate_customer_rules() → validate_account_rules() → validate_transaction_rules() → validate_policy_rules() → validate_claim_rules() → log_all_violations() |

---

## 06_DASHBOARDS/ - SQL Queries for Dashboards
| File | Main Purpose | Queries to Build |
|------|--------------|-----------------|
| quality_dashboard.sql | Data quality monitoring | Overall quality score → Table breakdown → Data freshness → Failed checks → Quality trend |
| performance_dashboard.sql | Performance tracking | Query time per table → Storage metrics → Partition effectiveness → Z-ORDER effectiveness |
| compliance_dashboard.sql | Compliance monitoring | Compliance score → SARs filed → KYC status → Risk summary |

---

## SCRIPTS/ - Operational Tasks
| File | Main Purpose | Steps |
|------|--------------|-------|
| bootstrap.sh | Project initialization | Verify CLI → Authenticate → Create directory structure → Run all setup notebooks → Create configs → Initialize git |
| deploy.sh | Deploy to Databricks | Validate files → Upload notebooks → Create jobs → Verify → Schedule → Print job URLs |
| health_check.py | Daily system health | Check connectivity → Check mounts → Check tables exist → Check last update → Check job status → Report quality → Alert on issues |
| cleanup.py | Maintenance & archival | Archive old raw data (>90 days) → VACUUM delta tables → OPTIMIZE tables → Delete test data → Archive old metrics → Update stats |

---

## EXECUTION ORDER & DEPENDENCIES

```
STEP 1: Setup (Once)
├── 01_create_catalogs.py
├── 02_create_schemas.py
└── 03_mount_storage.py
    ↓
STEP 2: Daily Bronze (All 7 can run in PARALLEL)
├── 01_ingest_customers.py
├── 02_ingest_accounts.py
├── 03_ingest_transactions.py
├── 04_ingest_policies.py
├── 05_ingest_claims.py
├── 06_ingest_providers.py
└── 07_ingest_events.py
    ↓ Wait for all Bronze complete
STEP 3: Daily Silver (All 7 can run in PARALLEL, depends on Bronze)
├── 01_transform_customers.py (SCD Type 2 merge)
├── 02_transform_accounts.py
├── 03_transform_transactions.py (PARTITION monthly)
├── 04_transform_policies.py (PARTITION yearly)
├── 05_transform_claims.py (PARTITION monthly, JOIN policies)
├── 06_transform_providers.py (AGGREGATE from claims)
└── 07_transform_events.py (PARTITION daily)
    ↓ Wait for all Silver complete
STEP 4: Daily Gold (All 7 can run in PARALLEL, depends on Silver)
├── 01_customer_360.py
├── 02_fraud_detection.py
├── 03_claims_risk_analysis.py
├── 04_compliance_reporting.py
├── 05_data_quality_metrics.py
├── 06_cost_optimization.py
└── 07_metadata_config.py
    ↓ After gold completes
STEP 5: Post-Processing
├── Refresh dashboards (quality/performance/compliance)
├── health_check.py (monitor)
└── cleanup.py (weekly archive & optimize)
```

---

## COMMON PATTERNS AT EACH LAYER

### BRONZE (Ingestion Layer)
```
1. Read source (CSV/JSON/Parquet)
2. Add metadata columns:
   - load_timestamp = NOW()
   - source_system = "source_name"
   - load_date = TODAY()
3. Minimal validation (critical fields not null)
4. Write mode: APPEND (preserve history)
5. Partition: By load_date
```

### SILVER (Transformation Layer)
```
1. Read bronze (latest load or date range)
2. Clean data:
   - Trim whitespace
   - Convert types
   - Lowercase strings
3. Deduplicate:
   - Group by primary key
   - Keep latest by load_timestamp
4. Validate:
   - NOT NULL checks
   - Business rule validation
   - Referential integrity (FKs)
5. Add computed columns (age_days, is_active, ratios, etc.)
6. For CUSTOMERS only:
   - SCD Type 2: MERGE logic
   - Close old records, open new ones
7. For all others:
   - OVERWRITE (current state only)
8. Optimize:
   - PARTITION by business date
   - Z-ORDER by hot lookup columns
```

### GOLD (Analytics Layer)
```
1. Join relevant silver tables
2. Aggregate metrics:
   - COUNT, SUM, AVG, MAX, MIN
   - GROUP BY key dimensions
3. Calculate scores/indicators:
   - Risk scores
   - Anomaly detection
   - Trend indicators
4. Filter/flag based on business rules:
   - Fraud threshold
   - Compliance rules
   - Quality thresholds
5. Write mode: OVERWRITE (fresh snapshot each run)
6. Optimize: Z-ORDER by key columns
```

---

## KEY CONCEPTS

| Concept | When Used | Why |
|---------|-----------|-----|
| **APPEND Mode** | Bronze | Keep all historical loads |
| **OVERWRITE Mode** | Silver (most), Gold | Current state only |
| **MERGE Logic** | Silver (customers SCD Type 2) | Track changes over time |
| **SCD Type 2** | Customers only | Historical dimension tracking |
| **PARTITION by date** | Silver/Gold | Performance: query only relevant data |
| **Z-ORDER** | Silver/Gold | Performance: fast lookups on key columns |
| **Deduplicate** | Silver | One record per key, keep latest |
| **Denormalize** | Gold | Pre-join data for fast queries |
| **Aggregate** | Gold | Pre-calculate metrics |

---

## FILE LOCATIONS IN PROJECT

```
data/raw/                      ← Raw source files (CSV/JSON)
notebooks/01_setup/            ← Initialization (run once)
notebooks/02_bronze/           ← Ingestion (run daily, parallel)
notebooks/03_silver/           ← Transformation (run daily, parallel)
notebooks/04_gold/             ← Analytics (run daily, parallel)
notebooks/05_utilities/        ← Helper functions (import in other notebooks)
notebooks/06_dashboards/       ← Dashboard SQL queries
config/                        ← Configuration files
dbt/                           ← Optional: DBT models
scripts/                       ← Operational scripts
documentation/                 ← Data mapping, runbooks
tests/                         ← Unit/integration/quality tests
```

---

**Quick Tip**: When you write each notebook, follow this template:

```
1. IMPORT libraries
2. DEFINE constants (paths, table names)
3. READ source data
4. CLEAN/TRANSFORM data
5. VALIDATE data (log issues)
6. WRITE to target table
7. LOG summary (row counts, timestamps, warnings)
```

---

**Print this page and keep it on your desk! Each file has one clear job.**