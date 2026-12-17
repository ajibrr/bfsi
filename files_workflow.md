# BFSI Databricks Project - Python Files Workflow Guide

> **Architecture:** Proper Medallion (Bronze → Silver → Gold)
> **Validation:** Silver layer ONLY (no duplication)
> **Quarantine:** silver.QUARANTINE.* tables for invalid records

---

## 📦 SETUP NOTEBOOKS (01_setup/)

### 01_create_catalogs.py
**Purpose**: Initialize Unity Catalog structure

1. Check if main catalog exists (e.g., "bfsi_catalog")
2. Create catalog if not exists
3. Create three schemas within catalog:
   - bronze (for raw data)
   - silver (for cleaned data)
   - gold (for analytics)
4. Verify all schemas created successfully
5. Print confirmation message with catalog/schema paths

---

### 02_create_schemas.py
**Purpose**: Create detailed schema structure with locations

1. Verify catalogs exist from previous step
2. For each schema (bronze, silver, gold):
   - Define schema location (ADLS path)
   - Set schema owner/permissions
   - Create schema with location
   - Add schema comments/documentation
3. Create additional schemas if needed:
   - utils (for utility/helper tables)
   - audit (for audit logs)
4. Verify all schemas created with correct paths
5. List all schemas and their properties

---

### 03_mount_storage.py
**Purpose**: Mount Azure ADLS storage to Databricks

1. Get storage credentials from Databricks Secrets:
   - Storage account name
   - Container name
   - Tenant ID
   - Service Principal credentials
2. Check if mount point already exists
3. If not exists, create mount point at:
   - /mnt/adls (main mount)
4. Test mount by listing files
5. Verify read/write permissions
6. Create subdirectory structure:
   - /mnt/adls/bronze
   - /mnt/adls/silver
   - /mnt/adls/gold
   - /mnt/adls/raw
7. Print all mount points and their paths

---

## 🔵 BRONZE LAYER NOTEBOOKS (02_bronze/)

### 🏛️ MEDALLION ARCHITECTURE - BRONZE RESPONSIBILITIES

**Purpose:** Preserve raw data from source as immutable archive

**Bronze Layer DOES:**
- ✅ Read source data (CSV/JSON/Parquet)
- ✅ Validate schema (columns exist, types match schema)
- ✅ Add metadata (load_timestamp, source_system, source_file_format, load_date)
- ✅ Track basic metrics (row count, missing count per column)
- ✅ Write immutable data (never update, only append)

**Bronze Layer DOES NOT:**
- ❌ Data cleaning (trim, lowercase, standardize)
- ❌ Business rule validation (nulls, types, amounts, dates)
- ❌ Deduplication
- ❌ Quarantine invalid records
- ❌ Any transformations

**Why:** Bronze is the source-of-truth archive. All processing happens in Silver.

**Summary Metrics** (from each Bronze file):
```json
{
  "records_read": 1000,
  "records_written": 1000,
  "schema_validation": { "valid": true, "columns": [...] },
  "status": "SUCCESS",
  "note": "Raw data - validation in SILVER layer"
}
```

---

### 01_ingest_customers.py
**Purpose**: Ingest customer data from source (Bronze layer)

1. Define configuration:
   - Source path: /data/raw/customers/
   - Target table: bronze.raw_customers
   - Source system: customer_api_v1

2. Define schema (expected columns and types):
   - customer_id (STRING, NOT NULL)
   - first_name, last_name (STRING, NOT NULL)
   - email, phone (STRING, optional)
   - date_of_birth (DATE, NOT NULL)
   - address, city, state, country (STRING, optional)
   - kyc_status (STRING, optional)

3. Detect source format:
   - CSV/JSON/Parquet detection
   - Fail if ambiguous

4. Read source data:
   - Apply schema validation
   - Read all records as-is
   - No transformations

5. Add metadata ONLY:
   - load_timestamp (when ingested)
   - source_system (customer_api_v1)
   - source_file_format (detected format)
   - load_date (for partitioning)

6. Validate schema:
   - Check columns match expected schema
   - Check data types match
   - Log any schema violations
   - ❌ NO business rule validation

7. Write to Bronze:
   - Target: bronze.raw_customers
   - Mode: APPEND (immutable log)
   - Partition by load_date
   - Enable merge schema

8. Log summary:
   - Records read
   - Records written
   - Schema validation results
   - Timestamp

---

### 02_ingest_accounts.py
**Purpose**: Ingest account data from source (Bronze layer)

1. Define configuration (source, target, system)
2. Define schema (expected columns, types)
3. Detect source format
4. Read source data as-is (NO transformations)
5. Add metadata only:
   - load_timestamp
   - source_system (banking_core_v1)
   - source_file_format
   - load_date
6. Validate schema (columns exist, types match)
7. Write to bronze.raw_accounts
   - Mode: APPEND
   - Partition by load_date
8. Return simple summary: records_read, records_written, status

**Note:** All business rule validation (balance >= 0, account_type enum, etc.) happens in SILVER layer

---

### 03_ingest_transactions.py
**Purpose**: Ingest transaction data (Bronze layer - HIGH VOLUME)

Same as 02_ingest_accounts but optimized for performance:
1. Read source (HIGH VOLUME - optimize read)
2. Add metadata only
3. Validate schema
4. Coalesce for performance optimization (100 partitions)
5. Write to bronze.raw_transactions
   - Mode: APPEND
   - Partition by load_date
   - Coalesced for fewer file count
6. Return summary

**Note:** All business rule validation (amount > 0, type enum, date logic) happens in SILVER layer

---

### 04_ingest_policies.py
**Purpose**: Ingest policy data (Bronze layer)

1. Read from /data/raw/policies/
2. Add metadata only
3. Validate schema
4. Write to bronze.raw_policies (APPEND mode, partitioned by load_date)
5. Return summary

**Note:** Business rule validation happens in SILVER layer

---

### 05_ingest_claims.py
**Purpose**: Ingest claims data (Bronze layer)

1. Read from /data/raw/claims/
2. Add metadata only
3. Validate schema
4. Write to bronze.raw_claims (APPEND mode, partitioned by load_date)
5. Return summary

**Note:** Business rule validation happens in SILVER layer

---

### 06_ingest_providers.py
**Purpose**: Ingest provider reference data (Bronze layer - REFERENCE TABLE)

1. Read from /data/raw/providers/
2. Add metadata only
3. Validate schema
4. Write to bronze.raw_providers (APPEND mode, partitioned by load_date)
5. Return summary

**Note:** Business rule validation happens in SILVER layer

---

### 07_ingest_events.py
**Purpose**: Ingest event log data (Bronze layer - IMMUTABLE LOG)

1. Read from /data/raw/events/
2. Add metadata only
3. Validate schema
4. Write to bronze.raw_events (APPEND mode, partitioned by load_date)
   - APPEND-ONLY for immutable audit trail
5. Return summary

**Note:** Business rule validation happens in SILVER layer

---

## 🟢 SILVER LAYER NOTEBOOKS (03_silver/) - REFACTORED

### 🏛️ MEDALLION ARCHITECTURE - SILVER RESPONSIBILITIES

**Purpose:** Apply ALL validation, clean data, split valid/invalid, create analytics-ready tables

**Silver Layer DOES:**
- ✅ Read from bronze.raw_* (raw, unvalidated data)
- ✅ Data cleaning (trim, lowercase, standardize)
- ✅ Deduplication (remove duplicates by key)
- ✅ **ALL business rule validation** (moved from Bronze)
- ✅ Referential integrity checks (FK validation)
- ✅ **Quarantine separation:**
  - Valid records → silver.* (analytics-ready)
  - Invalid records → silver.QUARANTINE.* (for review)
- ✅ Z-ORDER for performance on large tables

**Silver Layer DOES NOT:**
- ❌ Schema validation (trust Bronze)
- ❌ Joins (that's Gold layer)
- ❌ Aggregations (that's Gold layer)
- ❌ Business logic (that's Gold layer)

**Why:** Single point of validation reduces duplication and ensures clean data for all downstream users

### Quarantine Strategy in Silver

All invalid records go to `silver.QUARANTINE.*` with metadata:
- `quarantine_reason`: "VALIDATION_FAILED"
- `quarantine_timestamp`: When quarantined
- `quarantine_status`: "PENDING_REVIEW" (for workflow)
- All original columns preserved

**Quarantine Tables:**
- silver.QUARANTINE.customers
- silver.QUARANTINE.accounts
- silver.QUARANTINE.transactions
- silver.QUARANTINE.policies
- silver.QUARANTINE.claims
- silver.QUARANTINE.providers
- silver.QUARANTINE.events

### Validation Rules by Entity

#### Customers
- NULL check: customer_id, first_name, last_name
- Age: 18-120 years
- KYC status: IN ('Verified', 'Pending', 'Rejected') OR NULL
- Quarantine any record failing ANY rule

#### Accounts
- NULL check: account_id, customer_id
- Balance >= 0 (no negative)
- Type: IN ('Checking', 'Savings', 'Money Market')
- Status: IN ('Active', 'Inactive', 'Closed')
- opened_date <= TODAY

#### Transactions
- NULL check: transaction_id, account_id, customer_id
- Amount > 0 (strictly positive)
- Type: IN ('Debit', 'Credit')
- transaction_date <= NOW

#### Policies
- NULL check: policy_id, customer_id
- Premium > 0
- Type: IN ('Life', 'Health', 'Auto', 'Home')
- Status: IN ('Active', 'Inactive', 'Lapsed')
- start_date <= TODAY
- end_date >= start_date OR end_date IS NULL

#### Claims
- NULL check: claim_id, policy_id, customer_id
- Amount > 0
- Status in valid list
- claim_date <= TODAY

#### Providers
- NULL check: provider_id, provider_name
- Type in valid list
- Risk rating in valid list

#### Events
- NULL check: event_id, entity_id, event_timestamp
- Type in valid list
- Entity type in valid list
- event_timestamp <= NOW

### Summary Metrics (from each Silver file):
```json
{
  "source_table": "bronze.raw_customers",
  "target_table": "silver.customers",
  "quarantine_table": "silver.QUARANTINE.customers",
  "records_read": 1000,
  "records_valid": 950,
  "records_quarantined": 50,
  "quality_pass_rate_pct": 95.0,
  "validation": { "nulls": {...}, "age": {...}, "kyc": {...} },
  "status": "SUCCESS"
}
```

### Monitoring Quarantine

**View quarantine records:**
```sql
SELECT *
FROM silver.QUARANTINE.customers
WHERE quarantine_status = 'PENDING_REVIEW'
AND load_date >= DATE_SUB(CURRENT_DATE(), 7)
ORDER BY quarantine_timestamp DESC;
```

**Quality metrics:**
```sql
SELECT
  load_date,
  COUNT(*) as quarantine_count,
  (SELECT COUNT(*) FROM silver.customers WHERE load_date = CURRENT_DATE()) as valid_count
FROM silver.QUARANTINE.customers
WHERE load_date = CURRENT_DATE()
GROUP BY load_date;
```

---

### 01_transform_customers.py
**Purpose**: Validate & clean bronze.raw_customers → silver.customers + silver.QUARANTINE.customers

1. Read from bronze.raw_customers (unvalidated raw data)

2. Data cleaning:
   - Trim whitespace from all strings
   - Convert email to lowercase
   - Standardize all text fields

3. Deduplication:
   - Remove duplicate customer_id (keep latest by load_timestamp)
   - Log duplicate count

4. Data validation (ALL business rules):
   - NULL check: customer_id, first_name, last_name
   - Age validation: 18-120 years old (from date_of_birth)
   - KYC status: IN ('Verified', 'Pending', 'Rejected') OR NULL

5. Quarantine separation:
   - Identify records failing ANY validation
   - Split into:
     - valid_df: Passes all validations
     - quarantine_df: Fails any validation

6. Add computed columns (valid records only):
   - customer_age = DATEDIFF(date_of_birth, TODAY)
   - kyc_verified_date = TODAY (if status='Verified')

7. Write to Silver (2 tables):
   - silver.customers (valid): OVERWRITE mode, partition by load_date, Z-ORDER by customer_id
   - silver.QUARANTINE.customers (invalid): APPEND mode, partition by load_date

8. Log summary:
   - records_read, records_valid, records_quarantined
   - quality_pass_rate_pct
   - Validation details (nulls, age, KYC)

---

### 02_transform_accounts.py
**Purpose**: Validate & clean bronze.raw_accounts → silver.accounts + quarantine

1. Read from bronze.raw_accounts
2. Data cleaning: Trim, standardize currency (uppercase)
3. Deduplication: Remove duplicates by account_id
4. Data validation:
   - NULL check: account_id, customer_id
   - Balance >= 0 (no negative)
   - Account type: IN ('Checking', 'Savings', 'Money Market')
   - Status: IN ('Active', 'Inactive', 'Closed')
   - opened_date <= TODAY
5. Quarantine separation: Split valid/invalid records
6. Add computed columns (valid records):
   - account_age_days = DATEDIFF(opened_date, TODAY)
7. Write to Silver:
   - silver.accounts (valid): OVERWRITE, partition by load_date
   - silver.QUARANTINE.accounts (invalid): APPEND, partition by load_date
8. Log summary: records, quality metrics

---

### 03_transform_transactions.py
**Purpose**: Validate & clean bronze.raw_transactions → silver.transactions (HIGH VOLUME)

1. Read from bronze.raw_transactions (high volume - optimize)
2. Data cleaning: Trim, standardize merchant categories
3. Deduplication: Remove duplicates by transaction_id
4. Data validation:
   - NULL check: transaction_id, account_id, customer_id
   - Amount > 0 (strictly positive)
   - Type: IN ('Debit', 'Credit')
   - transaction_date <= NOW
5. Quarantine separation: Split valid/invalid records
6. Add computed columns (valid records):
   - transaction_date_key = YYYYMMDD format
7. Write to Silver (with coalesce for performance):
   - silver.transactions (valid): OVERWRITE, partition by transaction_date (MONTHLY)
   - silver.QUARANTINE.transactions (invalid): APPEND, partition by load_date
8. Log summary: records, date range, quality metrics

---

### 04_transform_policies.py
**Purpose**: Validate & clean bronze.raw_policies → silver.policies + quarantine

1. Read from bronze.raw_policies
2. Data cleaning: Trim, parse dates
3. Deduplication: Remove duplicates by policy_id
4. Data validation:
   - NULL check: policy_id, customer_id
   - Premium > 0
   - Type: IN ('Life', 'Health', 'Auto', 'Home')
   - Status: IN ('Active', 'Inactive', 'Lapsed')
   - start_date <= TODAY
   - end_date >= start_date OR end_date IS NULL
5. Quarantine separation: Split valid/invalid records
6. Add computed columns (valid records):
   - days_active = DATEDIFF(end_date or TODAY, start_date)
   - is_active = (status='Active' AND end_date IS NULL)
7. Write to Silver:
   - silver.policies (valid): OVERWRITE, partition by start_date (YEARLY)
   - silver.QUARANTINE.policies (invalid): APPEND, partition by load_date
8. Log summary

---

### 05_transform_claims.py
**Purpose**: Validate & clean bronze.raw_claims → silver.claims + quarantine

1. Read from bronze.raw_claims
2. Data cleaning: Trim, parse dates, convert amounts
3. Deduplication: Remove duplicates by claim_id
4. Data validation:
   - NULL check: claim_id, policy_id, customer_id
   - Amount > 0
   - Status in valid list
   - claim_date <= TODAY
5. Quarantine separation: Split valid/invalid records
6. Add computed columns (valid records):
   - days_to_process = DATEDIFF(TODAY, claim_date)
   - processing_days = DATEDIFF(submission_date, claim_date)
7. Write to Silver:
   - silver.claims (valid): OVERWRITE, partition by claim_date (MONTHLY)
   - silver.QUARANTINE.claims (invalid): APPEND, partition by load_date
8. Log summary

---

### 06_transform_providers.py
**Purpose**: Validate & clean bronze.raw_providers → silver.providers + quarantine (REFERENCE TABLE)

1. Read from bronze.raw_providers (small reference dataset)
2. Data cleaning: Trim, standardize
3. Deduplication: Remove duplicates by provider_id
4. Data validation:
   - NULL check: provider_id, provider_name
   - Type in valid list
   - Risk rating in valid list
5. Quarantine separation: Split valid/invalid records
6. Write to Silver (no partitioning - reference data):
   - silver.providers (valid): OVERWRITE
   - silver.QUARANTINE.providers (invalid): APPEND, partition by load_date
7. Log summary

---

### 07_transform_events.py
**Purpose**: Validate & clean bronze.raw_events → silver.events (IMMUTABLE LOG)

1. Read from bronze.raw_events
2. Data cleaning: Trim, parse timestamps, standardize entities
3. Deduplication: Remove duplicates by event_id
4. Data validation:
   - NULL check: event_id, entity_id, event_timestamp
   - Type in valid list
   - Entity type in valid list
   - event_timestamp <= NOW
5. Quarantine separation: Split valid/invalid records
6. Add computed columns:
   - event_date = DATE from event_timestamp (for partitioning)
7. Write to Silver (APPEND-ONLY for immutable log):
   - silver.events (valid): APPEND mode, partition by event_date (DAILY)
   - silver.QUARANTINE.events (invalid): APPEND mode, partition by load_date
8. Log summary

---

## 🟡 GOLD LAYER NOTEBOOKS (04_gold/)

### 🏛️ MEDALLION ARCHITECTURE - GOLD RESPONSIBILITIES

**Purpose:** Business logic, aggregations, and KPIs (Trust that Silver data is valid)

**Gold Layer DOES:**
- ✅ Read from silver.* tables (assume data is valid)
- ✅ Joins (customer_360, policy details, etc.)
- ✅ Aggregations (counts, sums, averages)
- ✅ Derived metrics (risk scores, fraud flags, ratios)
- ✅ Quality monitoring (NOT validation):
  - Record count reconciliation (Silver vs Gold)
  - Join loss detection
  - NULL count in aggregates
  - Metric variance detection
  - Data freshness checks
  - **Alert on issues** (but don't reject/block)

**Gold Layer DOES NOT:**
- ❌ Validation (that's Silver's job)
- ❌ Data cleaning (trust Silver)
- ❌ NULL checks (trust Silver)
- ❌ Type/enum validation (trust Silver)
- ❌ Quarantine invalid records

**Why:** Gold is fast because it trusts Silver. Quality monitoring is a safety net, not a validator.

---

### 01_customer_360.py
**Purpose**: Build customer_360_master table with all customer metrics

1. Read from silver.customers (filter is_current=TRUE)
2. Left join silver.accounts
3. Left join silver.transactions (aggregate):
   - Count of transactions (last 30, 90 days)
   - Sum of transactions
   - Average transaction
   - Max transaction
   - Last transaction date
4. Left join silver.policies:
   - Count active policies
   - Count lapsed policies
   - Total premium
5. Left join silver.claims (aggregate):
   - Count of claims (total, last 30 days)
   - Sum of claims
   - Claim to premium ratio
   - Last claim date
6. Calculate risk score:
   - Combine multiple factors (KYC status, claim patterns, transaction patterns)
   - Scale 0-100
7. Calculate relationship value:
   - Combine account balance + claim value + policy count
8. Add final metadata:
   - last_updated timestamp
9. Write to gold.customer_360_master:
    - Mode: OVERWRITE (daily refresh)
    - Partition by reporting_date or no partitioning (depends on size)
    - Z-ORDER by customer_id, risk_score
10. Data quality checks:
    - Row count compared to silver.customers
    - Risk score distribution
    - Null check on critical metrics
11. Log summary with insights

---

### 02_fraud_detection.py
**Purpose**: Build fraud_candidates table with fraud scoring

1. Read silver.transactions (last 30 days)
2. Calculate velocity score:
   - Count transactions in 24h windows per account
   - Assign score based on count threshold (0-100)
   - Compare against historical baseline
3. Calculate amount deviation score:
   - Calculate 90-day average amount per account
   - Calculate deviation percentage for each transaction
   - Assign score based on deviation
4. Calculate geographic anomaly score:
   - Track merchant locations per account
   - Detect unusual location changes
   - Assign score if location new or far from typical
5. Calculate merchant category anomaly:
   - Track typical merchant categories per account
   - Flag unusual category combinations
   - Assign score
6. Combine all scores with weights:
   - velocity_score * 0.3
   - amount_deviation * 0.3
   - geographic_anomaly * 0.2
   - merchant_category_anomaly * 0.2
   - Result: fraud_probability (0-1)
7. Flag transactions:
   - fraud_flag = TRUE if probability > 0.6
   - review_status = "New" if flagged, "Clean" otherwise
8. Add timestamp
9. Write to gold.fraud_candidates:
    - Mode: OVERWRITE (daily refresh)
    - Partition by transaction_date (optional)
    - Z-ORDER by customer_id, fraud_probability
10. Data quality checks:
    - Fraud flag distribution
    - Probability distribution
11. Log summary with fraud rate

---

### 03_claims_risk_analysis.py
**Purpose**: Build claims_risk_analysis table with risk scoring

1. Read silver.claims (last 12 months or all)
2. Join silver.policies to get premium_amount
3. Join silver.providers to get risk_rating
4. Calculate claim metrics:
   - claim_to_premium_ratio = claim_amount / premium_amount
   - high_claim_indicator = TRUE if ratio > 50%
5. Calculate frequency metrics:
   - Count claims per provider (12 month window)
   - Count claims per customer-policy combo
   - repeated_claim_indicator = TRUE if 3+ claims same customer/policy
6. Aggregate provider metrics:
   - Count total claims per provider
   - Average claim amount per provider
7. Calculate risk score (0-100):
   - High ratio: +30 points
   - Repeated claims: +25 points
   - High-risk provider: +25 points
   - Outlier claim amount: +20 points
8. Assign risk level:
   - 0-25: Low
   - 26-50: Medium
   - 51-75: High
   - 76-100: Critical
9. Recommend actions:
    - Low: Monitor
    - Medium: Review
    - High: Investigate
    - Critical: Flag for compliance review
10. Write to gold.claims_risk_analysis:
    - Mode: OVERWRITE (daily refresh)
    - Partition by claim_date (optional)
    - Z-ORDER by customer_id, policy_id, risk_score
11. Data quality checks:
    - Risk distribution
    - Claim count validation
12. Log summary with risk breakdown

---

### 04_compliance_reporting.py
**Purpose**: Build compliance reports (SAR, risk summary)

**Part A: Suspicious Activity Reports (SAR)**
1. Read silver.customers + silver.transactions + silver.policies
2. Identify suspicious activity:
   - High-value transactions (> threshold)
   - Rapid transaction sequences
   - Customers with PEP flags (Political Exposed Person)
   - Customers with Sanctions hits
   - Structuring patterns (multiple small transactions)
3. Group suspicious transactions by customer
4. Create SAR records:
   - report_id (auto-generate)
   - customer_id, account_id
   - sar_date = TODAY
   - submission_date = TODO (for submission to authorities)
   - transaction_count, total_amount
   - sar_reason (categorize: PEP, Sanctions, Structuring, Unusual_Activity)
   - investigation_status = "New"
5. Write to gold.compliance_sar:
    - Mode: APPEND (keep history of all reports)
    - Partition by report_date

**Part B: Compliance Risk Summary**
1. Aggregate metrics from gold.compliance_sar:
   - Count SARs filed (total, this month)
   - Count open investigations
2. Aggregate from silver.customers:
   - Count customers with kyc_status='Pending'
   - Count customers with kyc_status='Rejected'
   - Count high-risk customers
3. Calculate compliance score:
   - 100 - (pending_count*5 + rejected_count*10 + open_sars*15)
   - Min 0, max 100
4. Count recent violations
5. Write to gold.compliance_risk_summary:
    - Mode: OVERWRITE (daily snapshot)
    - Partition by reporting_date
6. Log summary

---

### 05_data_quality_metrics.py
**Purpose**: Build quality_metrics table with data quality scores

1. Define quality checks:
   - NULL count per column
   - Duplicate count per table
   - Data freshness (last update timestamp)
   - Record count reconciliation (Bronze vs Silver)
   - Business rule violations
2. For each critical table (customers, accounts, transactions, policies, claims):
   - Query NULL count per column
   - Query duplicate count
   - Compare current count vs expected count
   - Check if data is stale (last_update > threshold hours)
3. Run referential integrity checks:
   - Check if foreign keys exist in parent tables
4. For each check:
   - Calculate quality_score:
     - 100 - (null_pct * 10) - (duplicate_pct * 20) - (missing_fk_pct * 30)
     - Min 0, max 100
   - Assign status:
     - Pass: > 95
     - Warning: 80-95
     - Fail: < 80
   - Set action_required flag if < 90
5. Write metrics to gold.quality_metrics:
    - Mode: APPEND (keep history)
    - Partition by check_date
6. Create summary:
    - Overall quality score
    - Count of passing/failing tables
7. Log summary and alerts

---

### 06_cost_optimization.py
**Purpose**: Build cost_optimization_metrics table comparing strategies

1. Analyze current table configurations:
   - Get current partitioning strategy
   - Get current Z-ORDER columns
   - Get current storage size
   - Get current file count
2. Run benchmark queries:
   - For each critical query (e.g., "SELECT * FROM transactions WHERE customer_id='X'")
   - Measure query time WITH current strategy
   - Measure query time WITHOUT partitioning
   - Measure query time WITH different Z-ORDER columns
3. Simulate alternative strategies:
   - Alternative 1: No partitioning
   - Alternative 2: Different partition column
   - Alternative 3: No Z-ORDER
   - Alternative 4: Different Z-ORDER columns
4. For each strategy:
   - Estimate storage cost
   - Estimate query cost (based on data scanned)
   - Estimate total monthly cost
5. Calculate metrics:
   - Storage GB (current vs alternatives)
   - Avg query time (current vs alternatives)
   - Cost per query
   - Estimated monthly savings
6. Write to gold.cost_optimization_metrics:
    - Mode: APPEND (keep historical analysis)
    - Partition by analysis_date
7. Recommend best strategy:
    - Compare cost vs performance trade-off
    - Suggest which optimization to implement
8. Log summary with findings

---

### 07_metadata_config.py
**Purpose**: Build metadata_config table for self-documenting pipelines

1. Define metadata for each source:
   - source_name (e.g., "customer_api")
   - source_type (Database, API, File, Stream)
   - target_schema (bronze, silver, gold)
   - target_table
   - load_type (FULL, INCREMENTAL, CDC)
2. Define schedule:
   - Frequency (daily, hourly, etc.)
   - Cron expression
   - Owner email
3. Define SLA:
   - SLA minutes (expected completion time)
   - Retry count
   - Retry interval
4. Define processing:
   - Transformation logic type
   - Deduplication needed
   - Validation rules count
5. For each configuration:
   - Track last_run_timestamp
   - Track next_run_timestamp
   - Track status (Active, Inactive, Archived)
   - Track updated_at
6. Write to gold.metadata_config:
    - Mode: OVERWRITE (current configuration state)
    - Partition by source_type (optional)
7. Create summary:
    - Count of active sources
    - Count by type
    - Next scheduled runs
8. Log configuration

---

## 🛠️ UTILITIES NOTEBOOKS (05_utilities/)

### quality_framework.py
**Purpose**: Reusable data quality functions

1. Define function: validate_not_null(df, columns)
   - Check for NULL values in specified columns
   - Return count of NULLs
   - Log results

2. Define function: validate_unique(df, columns)
   - Check uniqueness of specified column(s)
   - Return duplicate count
   - Log results

3. Define function: validate_range(df, column, min_val, max_val)
   - Check if values in column are within range
   - Return count of violations
   - Log results

4. Define function: validate_format(df, column, pattern)
   - Check if values match regex pattern
   - Return count of non-matching values
   - Log results

5. Define function: validate_referential_integrity(source_df, target_df, source_key, target_key)
   - Check if foreign keys exist in target
   - Return orphaned record count
   - Log results

6. Define function: generate_quality_report(quality_results)
   - Compile all quality check results
   - Calculate overall quality score
   - Generate summary report
   - Return report

---

### logging_framework.py
**Purpose**: Centralized logging for all notebooks

1. Define function: log_start(notebook_name, source, target)
   - Log notebook start time
   - Log source and target
   - Log parameters

2. Define function: log_progress(step_name, record_count)
   - Log current step
   - Log records processed
   - Log timestamp

3. Define function: log_success(notebook_name, record_count, duration_seconds)
   - Log completion
   - Log summary metrics
   - Log duration

4. Define function: log_error(notebook_name, error_message, error_details)
   - Log error details
   - Log stack trace
   - Log timestamp

5. Define function: create_audit_record(table_name, operation, record_count, status)
   - Create audit log entry
   - Write to audit table
   - Log to notebook

---

### reconciliation.py
**Purpose**: Reconciliation between layers

1. Define function: reconcile_bronze_to_silver(bronze_table, silver_table)
   - Compare row counts (Bronze vs Silver)
   - Expected: Silver <= Bronze (after dedup)
   - Report any significant variance
   - Log detailed comparison

2. Define function: reconcile_silver_to_gold(silver_table, gold_table)
   - Compare aggregation logic
   - Verify key joins
   - Check for missing records
   - Report discrepancies

3. Define function: check_referential_integrity(primary_table, foreign_table, key)
   - Identify orphaned records
   - Report orphan count
   - Suggest data cleaning

4. Define function: generate_reconciliation_report(reconciliation_results)
   - Compile all reconciliation results
   - Highlight failures
   - Generate summary

---

### data_validation.py
**Purpose**: Common data validation rules

1. Define business rules:
   - Customer: age >= 18
   - Account: balance >= 0
   - Transaction: amount > 0
   - Policy: premium > 0, end_date >= start_date
   - Claim: amount > 0, submission >= claim_date
   - Provider: risk_rating in valid set

2. Define function: validate_customer_rules(df)
   - Check age >= 18
   - Check email format
   - Check required fields
   - Return violations

3. Define function: validate_account_rules(df)
   - Check balance >= 0
   - Check date constraints
   - Check foreign keys
   - Return violations

4. Define function: validate_transaction_rules(df)
   - Check amount > 0
   - Check dates not in future
   - Check foreign keys
   - Return violations

5. Define function: validate_policy_rules(df)
   - Check premium > 0
   - Check date logic
   - Check type in valid values
   - Return violations

6. Define function: validate_claim_rules(df)
   - Check amount > 0
   - Check date logic
   - Check foreign keys
   - Return violations

7. Define function: log_all_violations(violation_results)
   - Compile all violations
   - Flag record IDs
   - Generate violation report

---

## 📊 DASHBOARDS (06_dashboards/)

### quality_dashboard.sql
**Purpose**: SQL queries for Quality Dashboard in Databricks SQL

1. Query 1: Overall Quality Score
   - Calculate average quality score across all tables
   - Show trend over last 30 days

2. Query 2: Table Quality Breakdown
   - Quality score per table
   - NULL count per column
   - Duplicate count

3. Query 3: Data Freshness
   - Last update timestamp per table
   - Staleness indicator

4. Query 4: Failed Checks
   - List all failed quality checks
   - Count of failures per table
   - Action required flags

5. Query 5: Quality Trend
   - Quality score over time
   - Identify improving/degrading tables

---

### performance_dashboard.sql
**Purpose**: SQL queries for Performance Dashboard

1. Query 1: Query Performance
   - Average query time per table
   - Median query time
   - 95th percentile query time

2. Query 2: Storage Metrics
   - Storage size per table
   - File count per table
   - Compression ratio

3. Query 3: Partitioning Effectiveness
   - Files scanned vs records filtered
   - Partition elimination rate

4. Query 4: Z-ORDER Effectiveness
   - Query time with vs without Z-ORDER
   - Improvement percentage

---

### compliance_dashboard.sql
**Purpose**: SQL queries for Compliance Dashboard

1. Query 1: Compliance Score
   - Overall compliance score
   - Trend over time

2. Query 2: SARs Filed
   - Count of SARs (total, this month, open)
   - SAR reason breakdown

3. Query 3: KYC Status
   - Count pending KYC
   - Count rejected KYC
   - Pending duration

4. Query 4: Risk Summary
   - High-risk customer count
   - Risk score distribution

---

## 📂 SCRIPTS (scripts/)

### bootstrap.sh
**Purpose**: Initialize entire project from scratch

1. Check Databricks CLI is installed
2. Authenticate with Databricks workspace
3. Create directory structure in workspace
4. Run setup notebooks in order:
   - 01_create_catalogs.py
   - 02_create_schemas.py
   - 03_mount_storage.py
5. Create external volumes if needed
6. Initialize Git repository
7. Create initial configuration files
8. Log bootstrap completion

---

### deploy.sh
**Purpose**: Deploy all notebooks and configurations

1. Validate all notebook files exist
2. Validate all configuration files
3. Upload notebooks to Databricks workspace
4. Create Databricks jobs from job config
5. Verify job creation
6. Schedule all jobs
7. Log deployment summary
8. Print job IDs and URLs

---

### health_check.py
**Purpose**: Verify system health and data pipeline status

1. Check Databricks connectivity
2. Check storage mount points
3. Check catalog/schema existence
4. For each table:
   - Check table exists
   - Check last update timestamp
   - Check row count
   - Check for errors in last job run
5. Verify job status:
   - List running jobs
   - Alert if job running > threshold time
   - Check for failed jobs
6. Data quality:
   - Run sample quality checks
   - Report violations
7. Generate health summary
8. Alert if any critical issues found

---

### cleanup.py
**Purpose**: Clean up old data and archive history

1. Archive old raw data:
   - Move bronze tables data > 90 days to archive
   - Keep recent data for troubleshooting
2. Vacuum Delta tables:
   - Remove old file versions
   - Free up storage
3. Compact small files:
   - Run OPTIMIZE on all tables
   - Consolidate small files
4. Delete test/temp data:
   - Remove any temporary tables
   - Clean up debug logs
5. Archive old quality metrics:
   - Move old metrics to archive schema
   - Keep recent for trend analysis
6. Update table statistics:
   - Run ANALYZE TABLE
   - Update column stats for query optimizer
7. Log cleanup summary
8. Report space freed

---

## 🔄 EXECUTION FLOW SUMMARY - PROPER MEDALLION ARCHITECTURE

```
Raw Data (CSV/JSON/Parquet)
    ↓
SETUP PHASE (Once)
├── 01_create_catalogs.py
├── 02_create_schemas.py
└── 03_mount_storage.py
    ↓
DAILY INGESTION (Bronze Layer - Immutable Archive)
├── 01_ingest_customers.py       [Read → Add metadata → Write]
├── 02_ingest_accounts.py        [No validation! Trust Source]
├── 03_ingest_transactions.py    [High volume optimized]
├── 04_ingest_policies.py
├── 05_ingest_claims.py
├── 06_ingest_providers.py
└── 07_ingest_events.py          [APPEND-ONLY immutable log]
    ↓
DAILY VALIDATION & CLEANING (Silver Layer - Single Source of Truth)
├── 01_transform_customers.py    [Validate + Quarantine]
├── 02_transform_accounts.py     [ALL business rules HERE]
├── 03_transform_transactions.py [High volume, validated]
├── 04_transform_policies.py
├── 05_transform_claims.py
├── 06_transform_providers.py
└── 07_transform_events.py       [APPEND-ONLY validated]
         ↓
    ✅ Valid → silver.*
    ❌ Invalid → silver.QUARANTINE.*
    ↓
DAILY ANALYTICS (Gold Layer - Trust Silver Data)
├── 01_customer_360.py           [Business logic ONLY]
├── 02_fraud_detection.py        [No validation!]
├── 03_claims_risk_analysis.py
├── 04_compliance_reporting.py
├── 05_data_quality_metrics.py   [Monitor quality, not validate]
├── 06_cost_optimization.py
└── 07_metadata_config.py
    ↓
CONTINUOUS
├── Utilities (logging, reconciliation)
├── Dashboards (query Gold data)
└── Scripts (health check, cleanup)
```

## 📊 VALIDATION LOCATION REFERENCE

| Task | Bronze | Silver | Gold |
|------|--------|--------|------|
| Schema check | ✅ | ❌ | ❌ |
| File integrity | ✅ | ❌ | ❌ |
| Data cleaning | ❌ | ✅ | ❌ |
| Deduplication | ❌ | ✅ | ❌ |
| NULL validation | ❌ | ✅ | ❌ |
| Type/enum validation | ❌ | ✅ | ❌ |
| Amount/range checks | ❌ | ✅ | ❌ |
| Date logic validation | ❌ | ✅ | ❌ |
| FK referential integrity | ❌ | ✅ | ❌ |
| Quarantine split | ❌ | ✅ | ❌ |
| Business logic | ❌ | ❌ | ✅ |
| Quality monitoring | ❌ | ❌ | ✅ (alert only) |

---

## 📋 Dependencies & Order

**Must Run First**:
1. Setup notebooks (catalogs → schemas → mount)
2. Bronze ingestion (all can run in parallel)

**Then**:
3. Silver transformation (can run in parallel, but depends on Bronze completion)

**Finally**:
4. Gold analytics (depends on Silver completion)
5. Utilities run during/after each layer
6. Dashboards query Gold layer data

**Continuous**:
- Health check (daily, outside main pipeline)
- Cleanup (weekly, after successful runs)

---

**Document Version**: 1.0
**Created**: 2026-07-17