# 🏆 Gold Layer - Comprehensive Analytics Architecture with Detailed KPIs

## Overview
Gold layer transforms Silver tables into **business-ready analytics tables** with extensive KPIs, metrics, and dimensions for reporting, analytics, and business intelligence.

---

## 📋 Gold Layer Structure

```
GOLD LAYER (01_gold/)
├── 01_customer_360_master.py      → Customer 360° view + 25+ KPIs
├── 02_fraud_detection.py          → Fraud scoring + 8+ risk indicators
├── 03_claims_risk_analysis.py     → Claims analysis + 12+ risk metrics
├── 04_compliance_reporting.py     → Compliance + SAR reports + 6+ compliance metrics
├── 05_data_quality_metrics.py     → Quality tracking + 10+ quality indicators
├── 06_cost_optimization.py        → Storage & query optimization metrics
└── 07_metadata_config.py          → Pipeline metadata & configuration
```

---

## 📊 01 - CUSTOMER 360 MASTER (25+ KPIs)

**Purpose:** 360° customer view with comprehensive business metrics

### Table Structure
```
gold.customer_360_master
├── Customer Core Attributes (customer_id, name, kyc_status, age_group)
├── Customer Lifecycle Metrics
├── Financial Metrics
├── Product Metrics
├── Risk & Compliance Metrics
└── Engagement & Behavior Metrics
```

### KPI Categories & Definitions

#### A. Customer Lifecycle KPIs (5 KPIs)
| KPI | Definition | Formula | Business Use |
|-----|-----------|---------|--------------|
| **Customer_Tenure_Days** | Days since customer first joined | DATEDIFF(TODAY, first_customer_date) | Loyalty analysis |
| **Customer_Lifecycle_Stage** | Classification: New/Active/At-Risk/Lapsed | Based on activity + tenure | Segmentation |
| **Days_Since_Last_Activity** | Days since last transaction/policy change | DATEDIFF(TODAY, last_activity_date) | Engagement |
| **Customer_Status** | Active/Inactive/Closed | Based on account status | Pipeline health |
| **KYC_Completion_Days** | Days to complete KYC from onboarding | DATEDIFF(kyc_verified_date, created_date) | Process efficiency |

#### B. Financial Metrics (8 KPIs)
| KPI | Definition | Formula | Business Use |
|-----|-----------|---------|--------------|
| **Total_Account_Balance** | Sum of all account balances | SUM(account.balance) | AUM (Assets Under Management) |
| **Average_Account_Balance** | Average balance across accounts | AVG(account.balance) | Customer segment profiling |
| **Account_Count** | Number of accounts | COUNT(account_id) | Product penetration |
| **Total_Premium_Value** | Sum of all active policies | SUM(policy.premium_amount WHERE is_active=TRUE) | Revenue base |
| **Annual_Premium_Value** | Annualized premium revenue | SUM(premium) * 12 (if monthly) | Annual run rate |
| **Premium_Per_Account** | Average premium per account | Total_Premium / Account_Count | Product mix |
| **30_Day_Transaction_Volume** | Count of transactions last 30 days | COUNT(txn WHERE txn_date >= TODAY-30) | Activity level |
| **30_Day_Transaction_Total** | Sum of transaction amounts last 30 days | SUM(amount WHERE txn_date >= TODAY-30) | Velocity |

#### C. Claims & Risk KPIs (6 KPIs)
| KPI | Definition | Formula | Business Use |
|-----|-----------|---------|--------------|
| **Total_Claims_Count** | Lifetime number of claims | COUNT(claim_id) | Claim frequency |
| **Total_Claims_Amount** | Lifetime claim payout | SUM(claim_amount) | Claims exposure |
| **Claim_To_Premium_Ratio** | Claims vs premiums paid | Total_Claims_Amount / Total_Premium_Value | Profitability |
| **30_Day_Claims_Count** | Claims filed last 30 days | COUNT(claim WHERE claim_date >= TODAY-30) | Recent activity |
| **Average_Days_To_Claim_Resolution** | Avg processing time | AVG(DATEDIFF(claim_closed_date, claim_date)) | Process efficiency |
| **High_Risk_Claim_Flag** | TRUE if claim_ratio > 50% | Claim_To_Premium_Ratio > 50 | Risk assessment |

#### D. Risk & Compliance KPIs (4 KPIs)
| KPI | Definition | Formula | Business Use |
|-----|-----------|---------|--------------|
| **KYC_Status** | Verified/Pending/Rejected | kyc_status field | Compliance |
| **Risk_Score** | 0-100 composite risk score | See calculation below | Risk management |
| **Fraud_Probability** | 0-1 likelihood of fraud | From fraud_detection table | Fraud prevention |
| **Compliance_Alert_Flag** | TRUE if PEP/Sanctions/Structuring | Boolean from compliance checks | Regulatory |

#### E. Engagement Metrics (2 KPIs)
| KPI | Definition | Formula | Business Use |
|-----|-----------|---------|--------------|
| **Product_Diversity** | Number of different product types | COUNT(DISTINCT policy_type) + account_type | Cross-sell opportunity |
| **Channel_Preference** | Most used interaction channel | MODE(channel) | Marketing strategy |

### Risk Score Calculation (Composite)
```
Risk_Score = 0-100 (weighted sum)

Components:
- KYC Status Risk (0-20): Pending=15, Rejected=20, Verified=0
- Claims Behavior (0-30): High ratio=30, Medium=15, Low=0
- Transaction Velocity (0-20): High unusual activity=20
- Age of Relationship (0-15): Very new=15, New=10, Established=0
- Compliance Alerts (0-15): Active alert=15, No alert=0

FORMULA:
Risk_Score = MIN(100,
  CASE WHEN kyc_status='Rejected' THEN 20
       WHEN kyc_status='Pending' THEN 15
       ELSE 0 END
  + CASE WHEN claim_to_premium_ratio > 50 THEN 30
         WHEN claim_to_premium_ratio > 25 THEN 15
         ELSE 0 END
  + CASE WHEN txn_velocity_zscore > 3 THEN 20
         WHEN txn_velocity_zscore > 2 THEN 10
         ELSE 0 END
  + CASE WHEN tenure_days < 30 THEN 15
         WHEN tenure_days < 90 THEN 10
         ELSE 0 END
  + CASE WHEN has_compliance_alert THEN 15
         ELSE 0 END
)
```

---

## 🚨 02 - FRAUD DETECTION (8+ Risk Indicators)

**Purpose:** Real-time fraud scoring and detection

### Table Structure
```
gold.fraud_candidates
├── Transaction Details (transaction_id, customer_id, amount, date)
├── Behavior Baseline (historical patterns per customer)
├── Anomaly Scores (8 different scoring dimensions)
├── Fraud Probability (0-1 composite score)
└── Recommended Actions (alert level, investigation status)
```

### Fraud Detection KPIs

#### A. Velocity Scores (3 KPIs)
| KPI | Definition | Formula | Threshold |
|-----|-----------|---------|-----------|
| **Transaction_Count_24h** | # transactions in last 24h | COUNT(txn WHERE txn_date >= NOW-24h) | Alert if > 10 |
| **Transaction_Amount_24h** | Sum of amounts last 24h | SUM(amount WHERE txn_date >= NOW-24h) | Alert if > 3x baseline |
| **Velocity_Score** | 0-100 based on frequency | MIN(100, (Count/Baseline * 30) + (Amount/Baseline * 30)) | >60 = suspicious |

#### B. Amount Deviation Scores (2 KPIs)
| KPI | Definition | Formula | Threshold |
|-----|-----------|---------|-----------|
| **Average_Transaction_Amount_90d** | 90-day moving average | AVG(amount WHERE date >= TODAY-90) | Baseline |
| **Amount_Deviation_Score** | Z-score of current vs avg | (Current_Amount - Average_90d) / StdDev_90d | Alert if |Z| > 3 |

#### C. Geographic Anomaly Scores (2 KPIs)
| KPI | Definition | Formula | Threshold |
|-----|-----------|---------|-----------|
| **Merchant_Location_History** | Set of locations per customer | Distinct(merchant_location) last 90 days | Baseline |
| **Geographic_Anomaly_Score** | Unusual location flag | IF new_location AND far_from_home THEN 40 ELSE 0 | >20 = alert |

#### D. Merchant Category Anomaly (1 KPI)
| KPI | Definition | Formula | Threshold |
|-----|-----------|---------|-----------|
| **Merchant_Category_Anomaly_Score** | Unusual category flag | IF new_category AND unusual_combo THEN 30 ELSE 0 | >15 = alert |

#### E. Composite Fraud Score (1 KPI)
| KPI | Definition | Formula | Alert Level |
|-----|-----------|---------|------------|
| **Fraud_Probability** | 0-1 likelihood | (Velocity*0.3 + Amount_Dev*0.3 + Geo*0.2 + Category*0.2) / 100 | >0.6 = HIGH, >0.4 = MEDIUM |

---

## ⚖️ 03 - CLAIMS RISK ANALYSIS (12+ Risk Metrics)

**Purpose:** Claims evaluation with risk scoring and recommendations

### Table Structure
```
gold.claims_risk_analysis
├── Claim Details (claim_id, policy_id, customer_id, amount)
├── Provider Profile (provider_id, risk_rating, claims_history)
├── Claim Metrics (8 calculated metrics)
├── Risk Assessment (risk_score, risk_level, recommended_action)
└── Audit Trail (who reviewed, when, decision)
```

### Claims Risk KPIs

#### A. Claim Ratio Metrics (3 KPIs)
| KPI | Definition | Formula | Risk Flag |
|-----|-----------|---------|-----------|
| **Claim_To_Premium_Ratio** | Claim vs policy premium | claim_amount / policy.premium_amount * 100 | >50% = HIGH |
| **Claim_To_Annual_Premium_Ratio** | Claim vs annualized premium | claim_amount / (premium * 12) * 100 | >20% = MEDIUM |
| **High_Claim_Indicator** | Flag for unusually high claims | ratio > 50% | TRUE/FALSE |

#### B. Frequency Metrics (3 KPIs)
| KPI | Definition | Formula | Risk Assessment |
|-----|-----------|---------|-----------------|
| **Customer_Claim_Frequency_12m** | # claims per customer last 12m | COUNT(claim WHERE customer AND date >= TODAY-365) | >3 = unusual |
| **Policy_Claim_Frequency_12m** | # claims on same policy | COUNT(claim WHERE policy AND date >= TODAY-365) | >2 = flag |
| **Provider_Claim_Volume_12m** | # claims processed by provider | COUNT(claim WHERE provider AND date >= TODAY-365) | >100 = high |

#### C. Provider Risk Metrics (3 KPIs)
| KPI | Definition | Formula | Risk Level |
|-----|-----------|---------|-----------|
| **Provider_Risk_Rating** | Categorized risk level | provider.risk_rating (Low/Med/High/Critical) | Critical = highest |
| **Provider_Average_Claim_Amount** | Avg claim per provider | AVG(claim_amount) GROUP BY provider_id | Compare to peers |
| **Provider_Claim_Approval_Rate** | % approved claims | COUNT(approved) / COUNT(*) BY provider | Low rate = flag |

#### D. Composite Risk Metrics (3 KPIs)
| KPI | Definition | Formula | Risk Calculation |
|-----|-----------|---------|-----------------|
| **Risk_Score** | 0-100 composite | High_ratio (30) + Repeated (25) + High_provider (25) + Outlier (20) | See formula below |
| **Risk_Level** | Categorical | 0-25: Low, 26-50: Med, 51-75: High, 76-100: Critical | Business action |
| **Recommended_Action** | Action classification | Low=Monitor, Med=Review, High=Investigate, Critical=Compliance | Process routing |

### Claims Risk Score Calculation
```
Risk_Score = 0-100

COMPONENTS:
1. High Claim Ratio (0-30 points)
   - >100%: 30 points
   - 50-100%: 20 points
   - 25-50%: 10 points

2. Claim Frequency (0-25 points)
   - >3 claims same customer: 25 points
   - >2 claims same policy: 15 points

3. Provider Risk (0-25 points)
   - Critical rating: 25 points
   - High rating: 15 points
   - Medium rating: 5 points

4. Claim Amount Outlier (0-20 points)
   - >3 std dev from mean: 20 points
   - >2 std dev: 10 points

Total = MIN(100, sum of above)
```

---

## 📋 04 - COMPLIANCE REPORTING (6+ Compliance Metrics)

**Purpose:** Regulatory compliance tracking and SAR (Suspicious Activity Report) generation

### Table Structure - Part A: SARs
```
gold.compliance_sar
├── Report Details (report_id, sar_date, submission_date)
├── Customer Info (customer_id, kyc_status)
├── Suspicious Indicators
│   ├── High_Value_Transactions
│   ├── Rapid_Transaction_Sequences
│   ├── PEP_Flag (Political Exposed Person)
│   ├── Sanctions_Hit
│   └── Structuring_Pattern
├── Investigation Status
└── Audit Trail
```

### Table Structure - Part B: Compliance Risk Summary
```
gold.compliance_risk_summary
├── KYC Metrics (pending/rejected counts)
├── SAR Metrics (filed/open/investigation counts)
├── Violations (count/severity)
├── Compliance Score (0-100)
└── Risk Assessment
```

### Compliance KPIs

#### A. KYC Metrics (3 KPIs)
| KPI | Definition | Formula | Target |
|-----|-----------|---------|--------|
| **KYC_Pending_Count** | Customers awaiting KYC | COUNT(customer WHERE kyc_status='Pending') | Minimize |
| **KYC_Rejected_Count** | Rejected KYC applications | COUNT(customer WHERE kyc_status='Rejected') | Minimize |
| **KYC_Verification_Rate** | % of Verified customers | COUNT(Verified) / COUNT(*) * 100 | >95% target |

#### B. SAR Metrics (3 KPIs)
| KPI | Definition | Formula | SLA |
|-----|-----------|---------|-----|
| **SAR_Filed_Count_YTD** | SARs filed year-to-date | COUNT(sar WHERE DATE_PART(year,sar_date)=YEAR(TODAY)) | Monitor trend |
| **SAR_Open_Count** | SARs still under investigation | COUNT(sar WHERE investigation_status='Open') | Close within 30 days |
| **SAR_By_Reason_Breakdown** | Distribution by reason | PEP/Sanctions/Structuring/Unusual | Identify patterns |

#### C. Compliance Risk Metrics (2 KPIs)
| KPI | Definition | Formula | Action |
|-----|-----------|---------|--------|
| **Compliance_Score** | 0-100 health score | 100 - (pending*5 + rejected*10 + open_sars*15) MIN 0 | >80 = healthy |
| **Compliance_Risk_Level** | High/Medium/Low | Based on score + open items | Alert if High |

---

## 📊 05 - DATA QUALITY METRICS (10+ Quality Indicators)

**Purpose:** Track data quality across all layers

### Table Structure
```
gold.quality_metrics
├── Check Date & Time
├── Source Table
├── Quality Dimensions
│   ├── Completeness (null %)
│   ├── Uniqueness (duplicate %)
│   ├── Validity (format/range %)
│   ├── Consistency (referential integrity %)
│   └── Freshness (staleness %)
├── Quality Score (0-100)
├── Status (Pass/Warning/Fail)
└── Recommended Actions
```

### Data Quality KPIs

#### A. Completeness Metrics (2 KPIs)
| KPI | Definition | Formula | Target |
|-----|-----------|---------|--------|
| **Null_Percentage_By_Column** | % of NULLs per column | COUNT(NULL) / COUNT(*) * 100 | <1% for critical |
| **Critical_Column_Null_Count** | Count of NULLs in PK/FK | COUNT(*) WHERE PK IS NULL | Must be 0 |

#### B. Uniqueness Metrics (2 KPIs)
| KPI | Definition | Formula | Target |
|-----|-----------|---------|--------|
| **Duplicate_Count_By_PK** | Duplicate records (same PK) | COUNT(*) - COUNT(DISTINCT PK) | Must be 0 |
| **Duplicate_Percentage** | % of duplicates | Duplicate_Count / COUNT(*) * 100 | <0.1% |

#### C. Validity Metrics (2 KPIs)
| KPI | Definition | Formula | Target |
|-----|-----------|---------|--------|
| **Format_Violations** | Invalid email/date/currency | COUNT(*) WHERE format invalid | <0.5% |
| **Range_Violations** | Out-of-range values | COUNT(*) WHERE value < min OR > max | <0.5% |

#### D. Consistency Metrics (2 KPIs)
| KPI | Definition | Formula | Target |
|-----|-----------|---------|--------|
| **FK_Orphan_Count** | Foreign keys without match | COUNT(*) LEFT JOIN target WHERE target IS NULL | Must be 0 |
| **Referential_Integrity_Score** | % of valid references | (COUNT(*) - Orphans) / COUNT(*) * 100 | 100% |

#### E. Freshness Metrics (2 KPIs)
| KPI | Definition | Formula | Target |
|-----|-----------|---------|--------|
| **Data_Staleness_Hours** | Hours since last update | DATEDIFF(hour, MAX(load_timestamp), NOW) | <24 hours |
| **SLA_Met** | Within expected update window | IF staleness <= SLA THEN TRUE | 100% |

#### F. Overall Quality Score (1 KPI)
| KPI | Definition | Formula | Action |
|-----|-----------|---------|--------|
| **Quality_Score** | Composite 0-100 | 100 - (null*10 + dup*20 + invalid*30 + orphan*30 + stale*10) MIN 0 | >95 = green |

---

## 💰 06 - COST OPTIMIZATION (5+ Cost Metrics)

**Purpose:** Monitor storage/compute costs and optimization opportunities

### Table Structure
```
gold.cost_optimization_metrics
├── Analysis Date
├── Current Configuration
│   ├── Partitioning Strategy
│   ├── Z-ORDER Status
│   ├── File Count
│   └── Storage Size GB
├── Query Performance
│   ├── Avg Query Time (ms)
│   ├── Data Scanned (GB)
│   └── Partition Elimination Rate (%)
├── Cost Metrics
│   ├── Monthly Storage Cost ($)
│   ├── Monthly Query Cost ($)
│   └── Total Cost ($)
├── Optimization Opportunities
│   ├── Estimated Savings ($)
│   └── Recommended Actions
└── Comparison Baseline
```

### Cost KPIs

#### A. Storage Metrics (3 KPIs)
| KPI | Definition | Formula | Target |
|-----|-----------|---------|--------|
| **Total_Storage_GB** | Sum of all table sizes | SUM(size_bytes) / 1024^3 | Monitor trend |
| **Storage_Growth_Rate** | Daily growth % | (Current - Yesterday) / Yesterday * 100 | <1% daily |
| **Monthly_Storage_Cost** | Estimated cost | Total_Storage_GB * $0.023/GB (example) | Optimize if >budget |

#### B. Query Performance Metrics (3 KPIs)
| KPI | Definition | Formula | Target |
|-----|-----------|---------|--------|
| **Avg_Query_Execution_Time_ms** | Average query time | AVG(query_duration) | <5000 ms |
| **Partition_Elimination_Rate** | % of partitions skipped | (Total_Partitions - Scanned) / Total * 100 | >80% = good |
| **File_Skipping_Rate** | % of files skipped via Z-ORDER | Files_Skipped / Total_Files * 100 | >70% = optimal |

#### C. Cost Metrics (2 KPIs)
| KPI | Definition | Formula | Action |
|-----|-----------|---------|--------|
| **Estimated_Monthly_Cost** | Total DBU + Storage cost | (Query_Hours * $0.40) + Storage_Cost | Budget vs actual |
| **Cost_Per_Query** | Average cost per query | Monthly_Cost / Query_Count | Trending metric |

---

## 📝 07 - METADATA CONFIG (Configuration Table)

**Purpose:** Self-documenting pipeline configuration

### Table Structure
```
gold.metadata_config
├── Source Configuration
│   ├── source_name
│   ├── source_type (Database/API/File/Stream)
│   ├── target_schema
│   └── target_table
├── Schedule Configuration
│   ├── frequency (daily/hourly/weekly)
│   ├── cron_expression
│   ├── owner_email
│   └── sla_minutes
├── Processing Configuration
│   ├── load_type (FULL/INCREMENTAL/CDC)
│   ├── deduplication_required (TRUE/FALSE)
│   ├── validation_rule_count
│   └── estimated_row_count
├── Status Tracking
│   ├── last_run_timestamp
│   ├── next_run_timestamp
│   ├── status (Active/Inactive/Archived)
│   └── updated_at
└── Monitoring
    ├── success_count (YTD)
    ├── failure_count (YTD)
    ├── avg_duration_seconds
    └── last_error_message
```

---

## 🔗 Relationships & Dependencies

```
SILVER LAYER INPUTS
├── silver.customers ──→ customer_360_master
├── silver.accounts  ──→ customer_360_master
├── silver.transactions ──→ fraud_detection
├── silver.policies ──→ customer_360_master, claims_risk_analysis
├── silver.claims ──→ claims_risk_analysis
├── silver.providers ──→ claims_risk_analysis
└── silver.events ──→ compliance_reporting

GOLD LAYER OUTPUTS
├── customer_360_master ──→ Customer analytics, segmentation, personalization
├── fraud_detection ──→ Real-time fraud alerts, investigation
├── claims_risk_analysis ──→ Claims review, reserve setting, profitability
├── compliance_reporting ──→ Regulatory filing, SAR submission
├── data_quality_metrics ──→ Data pipeline monitoring
├── cost_optimization ──→ FinOps, infrastructure tuning
└── metadata_config ──→ Pipeline orchestration, scheduling
```

---

## 📊 Total KPI Count

| Table | KPIs | Type |
|-------|------|------|
| customer_360_master | 25 | Business/Customer |
| fraud_detection | 8 | Risk/Fraud |
| claims_risk_analysis | 12 | Risk/Claims |
| compliance_reporting | 6 | Compliance/Regulatory |
| data_quality_metrics | 10 | Operations/Quality |
| cost_optimization | 8 | FinOps/Operations |
| metadata_config | 10+ | Metadata/Config |
| **TOTAL** | **79+ KPIs** | **Comprehensive** |

---

## 🎯 Delivery Format

Each Gold notebook will include:

✅ **Complete KPI Implementation**
- Explicit calculations for every KPI
- Business logic embedded in transformations
- Clear column naming (kpi_name, kpi_value, kpi_unit)

✅ **Composite Scoring**
- Weighted calculations
- Multi-component scoring
- Scoring documentation

✅ **Tiered Partitioning**
- Optimized for analytical queries
- Support for time-series analysis
- Drill-down capabilities

✅ **Audit & Lineage**
- Source traceability
- Calculation documentation
- Change tracking

✅ **Business-Ready Output**
- Organized columns by domain
- Clear documentation
- Ready for BI tools (Tableau/Power BI/Looker)

---

## 📈 Implementation Order

```
1. 01_customer_360_master.py      (Master analytics table)
2. 02_fraud_detection.py          (Real-time scoring)
3. 03_claims_risk_analysis.py     (Risk assessment)
4. 04_compliance_reporting.py     (Regulatory requirements)
5. 05_data_quality_metrics.py     (Quality tracking)
6. 06_cost_optimization.py        (Cost analysis)
7. 07_metadata_config.py          (Configuration)
```

All can run in parallel after Silver layer is complete.

---

**Status: Ready for Detailed Implementation** ✨