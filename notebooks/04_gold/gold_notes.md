# 📊 Complete Gold Layer - ALL 79+ KPIs Guide

## Overview

The Gold Layer contains **7 analytics tables** with **79+ KPIs** organized by business domain:

| Table | KPIs | Purpose |
|-------|------|---------|
| Customer 360 Master | 25 | 360° customer view with lifecycle, financial, risk metrics |
| Fraud Detection | 9 | Real-time fraud scoring and anomaly detection |
| Claims Risk Analysis | 12 | Claim frequency, ratios, and provider risk assessment |
| Compliance Reporting | 8 | KYC status, SAR detection, regulatory compliance |
| Data Quality Metrics | 10 | Quality assurance for all silver tables |
| Cost Optimization | 8 | Storage, compute, and efficiency tracking |
| Metadata Config | 7+ | Pipeline health, SLA compliance, performance tracking |

---

## 📋 TABLE 1: Customer 360 Master (25 KPIs)

### Purpose
Single source of truth for customer insights. Combines customer attributes, financial data, and risk metrics.

### Sources
- `silver.customers` (SCD Type 2, filter is_current=TRUE)
- `silver.accounts`
- `silver.transactions` (30-day window)
- `silver.policies`
- `silver.claims`

---

### GROUP 1: Lifecycle KPIs (5)

#### **kpi_01_tenure_days**
- **Formula:** `DATEDIFF(days, MIN(account_created_date), TODAY())`
- **Description:** How many days customer has been with the bank
- **Range:** 0 to unlimited
- **Example:** Customer since 2024-01-15 → 180 days
- **Use Case:** Segment by tenure for loyalty programs

#### **kpi_02_lifecycle_stage**
- **Formula:** 
  ```
  CASE WHEN tenure_days < 30 THEN 'New'
       WHEN tenure_days < 365 THEN 'Active'
       WHEN tenure_days < 1825 THEN 'Established'    (5 years)
       ELSE 'At_Risk' END
  ```
- **Values:** New | Active | Established | At_Risk
- **Example:** Customer with 400 days → 'Active'
- **Use Case:** Marketing campaigns by lifecycle stage

#### **kpi_03_days_since_last_activity**
- **Formula:** `DATEDIFF(days, MAX(transaction_date), TODAY())`
- **Description:** How many days since last transaction
- **Range:** 0 to unlimited
- **Alert:** If > 90 days, customer may be dormant
- **Example:** Last transaction 45 days ago → 45
- **Use Case:** Identify at-risk churning customers

#### **kpi_04_customer_status**
- **Formula:**
  ```
  CASE WHEN kyc_status='Verified' AND active_accounts > 0 THEN 'Active'
       ELSE 'Inactive' END
  ```
- **Values:** Active | Inactive
- **Description:** Is the customer currently active?
- **Example:** Verified KYC + has checking account → 'Active'
- **Use Case:** Filter for active customer analysis

#### **kpi_05_kyc_completion_days**
- **Formula:** `DATEDIFF(days, customer_creation_date, kyc_verified_date)`
- **Description:** How long KYC verification took
- **Range:** 0 to unlimited
- **Target:** < 7 days
- **Example:** Created on 2026-01-15, verified 2026-01-18 → 3 days
- **Use Case:** Measure onboarding efficiency

---

### GROUP 2: Financial KPIs (8)

#### **kpi_06_total_account_balance**
- **Formula:** `SUM(accounts.balance) GROUP BY customer_id`
- **Description:** Total money across all customer's accounts
- **Range:** >= 0
- **Example:** Checking $5,000 + Savings $15,000 → $20,000
- **Use Case:** Wealth management segmentation

#### **kpi_07_average_account_balance**
- **Formula:** `AVG(accounts.balance) GROUP BY customer_id`
- **Description:** Average balance per account
- **Range:** >= 0
- **Example:** 3 accounts totaling $30,000 → avg $10,000
- **Use Case:** Identify premium customers

#### **kpi_08_account_count**
- **Formula:** `COUNT(DISTINCT account_id) GROUP BY customer_id`
- **Description:** How many accounts customer has
- **Range:** 1 to unlimited
- **Example:** 1 checking + 1 savings + 1 money market → 3 accounts
- **Use Case:** Product adoption metrics

#### **kpi_09_total_premium_value**
- **Formula:** `SUM(policies.premium_amount) GROUP BY customer_id`
- **Description:** Total insurance premiums being paid
- **Range:** >= 0
- **Example:** Life=$100/mo + Health=$200/mo + Auto=$150/mo → $450/mo
- **Use Case:** Insurance revenue tracking

#### **kpi_10_annual_premium_value**
- **Formula:** `SUM(policies.premium_amount) * 12 GROUP BY customer_id`
- **Description:** Annualized insurance premium
- **Range:** >= 0
- **Example:** Monthly premium $450 → Annual $5,400
- **Use Case:** Customer lifetime value calculation

#### **kpi_11_30day_transaction_volume**
- **Formula:** `COUNT(transactions) WHERE transaction_date >= TODAY()-30 GROUP BY customer_id`
- **Description:** Number of transactions in last 30 days
- **Range:** 0 to unlimited
- **Example:** 45 transactions in past 30 days
- **Use Case:** Activity level, transaction frequency analysis

#### **kpi_12_30day_transaction_total**
- **Formula:** `SUM(transactions.amount) WHERE transaction_date >= TODAY()-30 GROUP BY customer_id`
- **Description:** Total amount transacted in last 30 days
- **Range:** >= 0
- **Example:** $15,500 transacted in past 30 days
- **Use Case:** Account velocity, cash flow analysis

#### **kpi_13_premium_per_account**
- **Formula:** `AVG(premium_amount / account_count) GROUP BY customer_id`
- **Description:** Average premium per account held
- **Range:** >= 0
- **Example:** $450 total premium / 3 accounts → $150/account
- **Use Case:** Policy penetration analysis

---

### GROUP 3: Claims & Risk KPIs (6)

#### **kpi_14_total_claims_count**
- **Formula:** `COUNT(DISTINCT claim_id) GROUP BY customer_id`
- **Description:** Total number of claims ever filed
- **Range:** 0 to unlimited
- **Example:** 3 claims total
- **Use Case:** Identify high-claim customers

#### **kpi_15_total_claims_amount**
- **Formula:** `SUM(claims.claim_amount) GROUP BY customer_id`
- **Description:** Total amount claimed (sum of all claims)
- **Range:** >= 0
- **Example:** Claims totaling $8,500
- **Use Case:** Claims loss tracking

#### **kpi_16_claim_to_premium_ratio**
- **Formula:** `(total_claims_amount / total_premium_value) * 100`
- **Description:** Claims paid vs premiums received (%)
- **Range:** 0 to unlimited (typically 0-200%)
- **Example:** $8,500 claims / $5,400 annual premium → 157%
- **Alert:** > 50% = HIGH_RISK_FLAG
- **Use Case:** Risk assessment, pricing analysis

#### **kpi_17_30day_claims_count**
- **Formula:** `COUNT(claims) WHERE claim_date >= TODAY()-30 GROUP BY customer_id`
- **Description:** Claims filed in last 30 days
- **Range:** 0 to unlimited
- **Example:** 1 claim in past month
- **Use Case:** Recent activity, trend analysis

#### **kpi_18_high_risk_claim_flag**
- **Formula:** `IF(claim_to_premium_ratio > 50%, TRUE, FALSE)`
- **Description:** Is this customer a high-risk claimant?
- **Values:** TRUE | FALSE
- **Example:** 157% ratio → TRUE (high risk)
- **Use Case:** Risk alerts, pricing decisions

#### **kpi_19_avg_days_to_resolution**
- **Formula:** `AVG(DATEDIFF(days, claim_date, resolution_date)) GROUP BY customer_id`
- **Description:** Average days to process and resolve claims
- **Range:** 0 to unlimited
- **Target:** < 30 days
- **Example:** Claims took avg 12 days to resolve
- **Use Case:** Customer service metrics, claims processing efficiency

---

### GROUP 4: Risk & Compliance KPIs (4)

#### **kpi_20_risk_score**
- **Formula:** 
  ```
  MIN(100, kyc_risk + claims_risk + fraud_risk)
  
  WHERE:
  kyc_risk = CASE WHEN kyc_status='Rejected' THEN 20
                  WHEN kyc_status='Pending' THEN 15
                  ELSE 0 END
  
  claims_risk = CASE WHEN claim_to_premium_ratio > 50% THEN 30
                     WHEN claim_to_premium_ratio > 25% THEN 15
                     ELSE 0 END
  
  fraud_risk = fraud_probability * 100 (0-100)
  ```
- **Range:** 0-100 (0=lowest risk, 100=highest risk)
- **Example:** kyc=0 + claims=15 + fraud=25 → risk_score=40 (MEDIUM)
- **Use Case:** Overall customer risk assessment

#### **kpi_21_kyc_status**
- **Formula:** Direct from `silver.customers.kyc_status`
- **Values:** Verified | Pending | Rejected
- **Description:** Customer's Know-Your-Customer verification status
- **Example:** Verified
- **Use Case:** Compliance reporting, customer onboarding status

#### **kpi_22_fraud_probability**
- **Formula:** Joined from `gold.fraud_detection` table
- **Range:** 0.0 to 1.0
- **Description:** AI-calculated probability of fraudulent activity
- **Example:** 0.15 = 15% fraud probability
- **Use Case:** Real-time fraud alerts

#### **kpi_23_compliance_alert_flag**
- **Formula:** `IF(open_sars > 0 OR risk_score > 80, TRUE, FALSE)`
- **Description:** Is there a compliance alert on this customer?
- **Values:** TRUE | FALSE
- **Example:** 1 open SAR → TRUE
- **Use Case:** Compliance monitoring dashboard

---

### GROUP 5: Engagement KPIs (2)

#### **kpi_24_product_diversity**
- **Formula:** `COUNT(DISTINCT policy_type) GROUP BY customer_id`
- **Description:** How many different product types customer has
- **Range:** 1 to 4 (Life, Health, Auto, Home typically)
- **Example:** Has Life + Auto + Health → 3 products
- **Use Case:** Cross-sell opportunities

#### **kpi_25_channel_preference**
- **Formula:** `MODE(transaction_channel) GROUP BY customer_id`
- **Description:** Most frequently used channel (Mobile, Web, Branch, ATM)
- **Values:** Mobile | Web | Branch | ATM | Mixed
- **Example:** Customer does 80% Mobile, 20% Web → 'Mobile'
- **Use Case:** Channel optimization, customer communication

---

## 📊 TABLE 2: Fraud Detection (9 KPIs)

### Purpose
Real-time fraud scoring per transaction and customer. Uses velocity, amount deviation, geographic anomalies, and merchant patterns.

### Sources
- `silver.transactions`
- `silver.accounts`
- `silver.customers`

---

### GROUP 1: Velocity Scoring (3)

#### **kpi_01_transaction_count_24h**
- **Formula:** `COUNT(transactions) WHERE transaction_date >= NOW()-24h GROUP BY customer_id`
- **Range:** 0 to unlimited
- **Example:** 15 transactions in past 24 hours
- **Use Case:** Spike detection

#### **kpi_02_velocity_score**
- **Formula:**
  ```
  velocity_score = (txn_count_24h / avg_daily_baseline) * 100
  
  WHERE:
  avg_daily_baseline = AVG(daily_txn_count) for past 90 days
  
  Alert if:
  - velocity_score > 150 → Moderate spike
  - txn_count > 2σ above baseline → High spike
  ```
- **Range:** 0-100+ (0=no transactions, 100=baseline)
- **Example:** Normal baseline 3 txn/day, today 15 → score=(15/3)*100=500 (ALERT!)
- **Use Case:** Rate-limiting, fraud alerts

#### **kpi_03_avg_amount_90d**
- **Formula:** `AVG(transaction.amount) WHERE transaction_date >= TODAY()-90 GROUP BY customer_id`
- **Range:** >= 0
- **Example:** Average transaction is $250
- **Use Case:** Baseline for deviation scoring

---

### GROUP 2: Amount Deviation Scoring (2)

#### **kpi_04_amount_deviation_score**
- **Formula:**
  ```
  z_score = (current_amount - avg_90d) / std_dev_90d
  deviation_score = MIN(100, |z_score| * 10)
  
  WHERE:
  std_dev_90d = Standard deviation of amounts in past 90 days
  
  Example:
  - avg = $250, std_dev = $50
  - current transaction = $450
  - z_score = (450-250)/50 = 4.0
  - deviation_score = MIN(100, 4.0 * 10) = 100 (ALERT!)
  ```
- **Range:** 0-100
- **Use Case:** Amount anomaly detection

#### **kpi_05_is_amount_outlier**
- **Formula:** `IF(|z_score| > 3, TRUE, FALSE)`
- **Description:** Is this transaction amount a statistical outlier?
- **Values:** TRUE | FALSE
- **Example:** z_score = 4.0 → TRUE (outlier)
- **Statistical Meaning:** > 3σ occurs ~0.27% of time (very rare)
- **Use Case:** Alert generation

---

### GROUP 3: Geographic Anomaly Detection (2)

#### **kpi_06_geographic_anomaly_score**
- **Formula:**
  ```
  CASE WHEN merchant_location NOT IN (customer_known_locations) AND 
            merchant_country != customer_home_country THEN 80
       WHEN merchant_country != customer_home_country THEN 40
       WHEN merchant_location NOT IN (customer_known_locations) THEN 25
       ELSE 0 END
  ```
- **Range:** 0-100
- **Example:** Transaction in new country → score = 40
- **Use Case:** Unauthorized use detection

#### **kpi_07_is_geographic_anomaly**
- **Formula:** `IF(geographic_anomaly_score > 50, TRUE, FALSE)`
- **Description:** Is this transaction geographically suspicious?
- **Values:** TRUE | FALSE
- **Example:** New country → score=40 → FALSE (not critical)
- **Use Case:** Combined with other signals

---

### GROUP 4: Merchant Category Anomaly (1)

#### **kpi_08_merchant_category_anomaly_score**
- **Formula:**
  ```
  CASE WHEN merchant_category NOT IN (customer_history_categories) AND 
            COUNT(prev_category_txn) = 0 THEN 30
       WHEN merchant_category CHANGED from last 5 txns THEN 20
       ELSE 0 END
  ```
- **Range:** 0-100
- **Example:** First gambling transaction → score = 30
- **Use Case:** Behavioral change detection

---

### GROUP 5: Composite Fraud Probability (1)

#### **kpi_09_fraud_probability**
- **Formula:**
  ```
  fraud_probability = (velocity_score*0.3 + 
                       amount_deviation_score*0.3 + 
                       geographic_anomaly_score*0.2 + 
                       merchant_category_score*0.2) / 100
  
  Result in range: 0.0 - 1.0
  
  Alert Levels:
  - 0.0 - 0.4 = LOW risk (green)
  - 0.4 - 0.6 = MEDIUM risk (yellow)
  - 0.6 - 1.0 = HIGH risk (red)
  ```
- **Range:** 0.0 to 1.0
- **Example:** 
  ```
  velocity=70, amount=40, geo=20, merchant=10
  prob = (70*0.3 + 40*0.3 + 20*0.2 + 10*0.2) / 100
       = (21 + 12 + 4 + 2) / 100
       = 0.39 (LOW risk)
  ```
- **Use Case:** Real-time transaction approval/denial

---

## ⚖️ TABLE 3: Claims Risk Analysis (12 KPIs)

### Purpose
Assess risk across individual claims, customers, policies, and providers. Identify high-risk claims patterns.

### Sources
- `silver.claims`
- `silver.policies` (for premium amounts)
- `silver.providers` (for provider risk ratings)

---

### GROUP 1: Claim Ratios (3)

#### **kpi_01_claim_to_premium_ratio**
- **Formula:** `(claim_amount / premium_amount) * 100`
- **Range:** 0% to unlimited (typically 0-200%)
- **Example:** Claim $8,000 / Annual Premium $5,400 → 148%
- **Use Case:** Loss assessment

#### **kpi_02_claim_to_annual_premium_ratio**
- **Formula:** `(claim_amount / (premium_amount * 12)) * 100`
- **Range:** 0% to unlimited
- **Example:** Same as above if annualized
- **Use Case:** Alternative ratio calculation

#### **kpi_03_high_claim_indicator**
- **Formula:** `IF(claim_to_premium_ratio > 50%, TRUE, FALSE)`
- **Values:** TRUE | FALSE
- **Description:** Is this claim unusually high relative to premiums?
- **Example:** 148% ratio → TRUE
- **Use Case:** Claims investigation trigger

---

### GROUP 2: Claim Frequency (3)

#### **kpi_04_customer_claim_frequency_12m**
- **Formula:** `COUNT(claims) WHERE customer_id = current_customer AND claim_date >= TODAY()-365`
- **Range:** 0 to unlimited
- **Alert:** IF > 3 claims → high frequency
- **Example:** Customer filed 4 claims in 12 months → 4
- **Use Case:** Identify frequent claimants

#### **kpi_05_policy_claim_frequency_12m**
- **Formula:** `COUNT(claims) WHERE policy_id = current_policy AND claim_date >= TODAY()-365`
- **Range:** 0 to unlimited
- **Alert:** IF > 2 claims → high frequency for single policy
- **Example:** This auto policy had 3 claims → 3
- **Use Case:** Policy-level risk assessment

#### **kpi_06_provider_claim_volume_12m**
- **Formula:** `COUNT(claims) WHERE provider_id = current_provider AND claim_date >= TODAY()-365`
- **Range:** 0 to unlimited
- **Example:** Provider processed 250 claims
- **Use Case:** Provider capacity, volume monitoring

---

### GROUP 3: Provider Risk (3)

#### **kpi_07_provider_risk_rating**
- **Formula:**
  ```
  CASE WHEN provider_approval_rate < 0.80 THEN 'Critical'
       WHEN provider_approval_rate < 0.90 THEN 'High'
       WHEN provider_approval_rate < 0.95 THEN 'Medium'
       ELSE 'Low' END
  
  WHERE:
  provider_approval_rate = COUNT(approved) / COUNT(total)
  ```
- **Values:** Low | Medium | High | Critical
- **Example:** Approval rate 75% → 'Critical' (many denials)
- **Use Case:** Provider performance evaluation

#### **kpi_08_provider_avg_claim_amount**
- **Formula:** `AVG(claim_amount) WHERE provider_id = current_provider`
- **Range:** >= 0
- **Example:** Provider's average claim is $15,000
- **Use Case:** Cost benchmarking

#### **kpi_09_provider_approval_rate**
- **Formula:** `COUNT(claims WHERE status='Approved') / COUNT(total_claims)`
- **Range:** 0.0 to 1.0 (0% to 100%)
- **Example:** Approved 190 of 200 claims → 0.95 (95%)
- **Default:** 0.95 if no claims data
- **Use Case:** Quality assurance

---

### GROUP 4: Composite Risk Assessment (3)

#### **kpi_10_risk_score**
- **Formula:**
  ```
  risk_score = MIN(100, ratio_points + frequency_points + provider_points)
  
  WHERE:
  ratio_points = CASE WHEN claim_to_premium_ratio > 100% THEN 30
                      WHEN claim_to_premium_ratio > 50% THEN 20
                      WHEN claim_to_premium_ratio > 25% THEN 10
                      ELSE 0 END
  
  frequency_points = CASE WHEN customer_freq_12m > 3 THEN 25
                          WHEN policy_freq_12m > 2 THEN 15
                          ELSE 0 END
  
  provider_points = CASE WHEN provider_risk='Critical' THEN 25
                         WHEN provider_risk='High' THEN 15
                         WHEN provider_risk='Medium' THEN 5
                         ELSE 0 END
  ```
- **Range:** 0-100
- **Example:** ratio=20 + freq=15 + provider=5 → 40
- **Use Case:** Overall claim risk

#### **kpi_11_risk_level**
- **Formula:**
  ```
  CASE WHEN risk_score >= 70 THEN 'Critical'
       WHEN risk_score >= 50 THEN 'High'
       WHEN risk_score >= 30 THEN 'Medium'
       ELSE 'Low' END
  ```
- **Values:** Low | Medium | High | Critical
- **Example:** risk_score=40 → 'Medium'
- **Use Case:** Risk categorization

#### **kpi_12_recommended_action**
- **Formula:**
  ```
  CASE WHEN risk_level = 'Critical' THEN 'Compliance_Review'
       WHEN risk_level = 'High' THEN 'Investigate'
       WHEN risk_level = 'Medium' THEN 'Review'
       ELSE 'Monitor' END
  ```
- **Values:** Monitor | Review | Investigate | Compliance_Review
- **Example:** risk_level='Medium' → 'Review'
- **Use Case:** Claims workflow routing

---

## 🔒 TABLE 4: Compliance Reporting (8 KPIs)

### Purpose
Monitor regulatory compliance including KYC status and Suspicious Activity Report (SAR) filing.

### Sources
- `silver.customers` (KYC status)
- `silver.transactions` (for SAR detection)
- `silver.policies`

---

### GROUP 1: KYC Metrics (3)

#### **kpi_01_kyc_pending_count**
- **Formula:** `COUNT(customers) WHERE kyc_status = 'Pending'`
- **Range:** 0 to unlimited
- **Example:** 42 customers still pending verification
- **Target:** < 5% of customer base
- **Use Case:** Onboarding queue monitoring

#### **kpi_02_kyc_rejected_count**
- **Formula:** `COUNT(customers) WHERE kyc_status = 'Rejected'`
- **Range:** 0 to unlimited
- **Example:** 3 customers rejected
- **Target:** < 1% of customer base
- **Use Case:** Compliance alert

#### **kpi_03_kyc_verification_rate**
- **Formula:** `(COUNT kyc='Verified' / COUNT total) * 100`
- **Range:** 0% to 100%
- **Example:** 1,200 verified / 1,250 total → 96%
- **Target:** > 95%
- **Use Case:** Compliance dashboard

---

### GROUP 2: SAR Detection & Filing (3)

#### SAR Detection Logic

**HIGH_VALUE Transactions:**
```
IF transaction.amount > $10,000 THEN flag_high_value
Count: How many high-value txns this customer
```

**RAPID_SEQUENCE:**
```
IF COUNT(transactions_same_day) > 10 THEN flag_rapid_sequence
Example: 15 transactions in 1 day from 1 account
```

**STRUCTURING (Pattern):**
```
IF COUNT(txns_customer) > 5 AND 
   SUM(amounts) > $50,000 AND 
   AVG(amount) < $5,000 
THEN flag_structuring
Example: 8 transactions averaging $4,800 = $38,400 total
```

**PEP (Politically Exposed Person):**
```
Default: FALSE
Can be manually flagged in customer profile
```

#### **kpi_04_sar_filed_ytd**
- **Formula:** `COUNT(SARs) WHERE sar_date >= START_OF_YEAR`
- **Range:** 0 to unlimited
- **Example:** 12 SARs filed year-to-date
- **Use Case:** Annual compliance reporting

#### **kpi_05_sar_open_count**
- **Formula:** `COUNT(SARs) WHERE status != 'Closed'`
- **Range:** 0 to unlimited
- **Example:** 3 SARs still open/pending
- **Target:** Resolve within 30 days
- **Use Case:** Open case tracking

#### **kpi_05_sar_reasons (Supporting Detail)**
- **Values:** High_Value | Rapid_Sequence | Structuring | PEP
- **Example:** SARs breakdown:
  ```
  High_Value: 5 SARs
  Rapid_Sequence: 2 SARs
  Structuring: 4 SARs
  PEP: 1 SAR
  Total: 12 SARs
  ```

---

### GROUP 3: Overall Compliance Score (2)

#### **kpi_06_compliance_score**
- **Formula:**
  ```
  score = 100 - (kyc_pending*5 + kyc_rejected*10 + open_sars*15)
  
  Example:
  100 - (5 pending * 5) - (2 rejected * 10) - (3 open * 15)
  = 100 - 25 - 20 - 45
  = 10 (very poor compliance)
  
  Final: MIN(MAX(score, 0), 100) = clamped to 0-100
  ```
- **Range:** 0-100 (100=perfect compliance, 0=severe issues)
- **Use Case:** Overall compliance health

#### **kpi_07_compliance_risk_level**
- **Formula:**
  ```
  CASE WHEN compliance_score >= 90 THEN 'Low'
       WHEN compliance_score >= 80 THEN 'Medium'
       ELSE 'High' END
  ```
- **Values:** Low | Medium | High
- **Example:** score=10 → 'High' risk
- **Use Case:** Regulatory dashboard

#### **kpi_08_recommended_action**
- **Formula:**
  ```
  CASE WHEN risk_level = 'High' THEN 'Escalate'
       WHEN risk_level = 'Medium' THEN 'Review'
       ELSE 'Monitor' END
  ```
- **Values:** Monitor | Review | Escalate
- **Use Case:** Action workflow

---

## ✅ TABLE 5: Data Quality Metrics (10 KPIs)

### Purpose
Continuous monitoring of data quality across all silver tables. Early warning for data issues.

### Sources
- `silver.customers`
- `silver.accounts`
- `silver.transactions`
- `silver.policies`
- `silver.claims`

---

### GROUP 1: Completeness (2)

#### **kpi_01_null_count_pk**
- **Formula:** `COUNT(*) WHERE primary_key_column IS NULL`
- **Example:** 5 customer records missing customer_id
- **Target:** = 0 (no NULL PKs)
- **Use Case:** Data integrity check

#### **kpi_01_null_pct_pk**
- **Formula:** `(null_count / total_rows) * 100`
- **Example:** 5 nulls / 10,000 rows → 0.05%
- **Target:** < 0.1%
- **Use Case:** Quality scoring

---

### GROUP 2: Uniqueness (2)

#### **kpi_02_duplicate_count**
- **Formula:** `COUNT(*) - COUNT(DISTINCT primary_key)`
- **Example:** 10,005 rows, 10,000 distinct IDs → 5 duplicates
- **Target:** = 0
- **Use Case:** Deduplication check

#### **kpi_02_duplicate_pct**
- **Formula:** `(duplicate_count / total_rows) * 100`
- **Example:** 5 / 10,000 → 0.05%
- **Target:** < 0.1%
- **Use Case:** Quality metric

---

### GROUP 3: Validity (2)

#### **kpi_03_format_violations**
- **Formula:** 
  ```
  COUNT(*) WHERE 
    (data_type_mismatch OR 
     column_regex_fail OR 
     value_range_exceed)
  
  Examples:
  - Email doesn't match email regex
  - Age > 150 years
  - Balance is negative
  ```
- **Example:** 3 invalid emails, 2 negative balances → 5 total
- **Target:** < 10 per table
- **Use Case:** Data quality alert

#### **kpi_03_format_violation_pct**
- **Formula:** `(violations / total_rows) * 100`
- **Example:** 5 / 10,000 → 0.05%
- **Target:** < 0.2%
- **Use Case:** Quality scoring

---

### GROUP 4: Consistency/Referential Integrity (2)

#### **kpi_04_fk_orphan_count**
- **Formula:** `COUNT(*) WHERE foreign_key NOT IN (parent_table_pk)`
- **Example:** Transaction references non-existent account → 2 orphans
- **Target:** = 0
- **Use Case:** Referential integrity

#### **kpi_04_referential_integrity_score**
- **Formula:** `((total - orphans) / total) * 100`
- **Example:** (10,000 - 2) / 10,000 → 99.98%
- **Target:** > 99.9%
- **Use Case:** Quality metric

---

### GROUP 5: Data Staleness (2)

#### **kpi_05_data_staleness_hours**
- **Formula:** `DATEDIFF(hours, MAX(dbt_loaded_at), CURRENT_TIMESTAMP())`
- **Example:** Last loaded 6 hours ago
- **Target:** < 24 hours
- **Use Case:** Data freshness check

#### **kpi_05_sla_met**
- **Formula:** `IF(staleness_hours < 24, TRUE, FALSE)`
- **Values:** TRUE | FALSE
- **Example:** 6 hours < 24 → TRUE (SLA met)
- **Use Case:** SLA compliance

---

### GROUP 6: Overall Quality (1+)

#### **kpi_06_quality_score**
- **Formula:**
  ```
  score = 100 - (null_pct*10 + dup_pct*20 + format_pct*30)
  
  Weights by severity:
  - Nulls: 10% impact (least critical)
  - Duplicates: 20% impact (medium)
  - Format violations: 30% impact (most critical)
  
  Example:
  100 - (0.05*10 + 0.05*20 + 0.05*30)
  = 100 - (0.5 + 1.0 + 1.5)
  = 97 (excellent quality)
  
  Final: MAX(MIN(score, 100), 0) = clamped to 0-100
  ```
- **Range:** 0-100
- **Target:** > 95%
- **Use Case:** Overall quality dashboard

#### **kpi_quality_status**
- **Formula:**
  ```
  CASE WHEN quality_score >= 95 THEN 'Pass'
       WHEN quality_score >= 80 THEN 'Warning'
       ELSE 'Fail' END
  ```
- **Values:** Pass | Warning | Fail
- **Use Case:** Alert triggering

---

## 💰 TABLE 6: Cost Optimization (8 KPIs)

### Purpose
Monitor storage, compute, and query efficiency to control costs.

### Sources
- Databricks `DESCRIBE DETAIL` (table sizes)
- Cloud storage metrics
- Query execution logs

---

### GROUP 1: Storage Metrics (3)

#### **kpi_01_total_storage_gb**
- **Formula:** `SUM(size_in_bytes) / (1024^3) for all gold tables`
- **Range:** >= 0 GB
- **Example:** Gold layer totals 90 MB = 0.09 GB
- **Use Case:** Cost calculation

#### **kpi_02_storage_growth_rate_pct**
- **Formula:** `((today_gb - yesterday_gb) / yesterday_gb) * 100`
- **Example:** 90 GB today, 87 GB yesterday → (3/87)*100 = 3.4% daily growth
- **Expected:** ~1.5% daily (extrapolates to ~550% yearly)
- **Use Case:** Trend analysis

#### **kpi_03_monthly_storage_cost**
- **Formula:** `total_storage_gb * $0.023 per GB`
- **Example:** 0.09 GB * $0.023 = $0.002 (in this dev environment)
- **Prod Example:** 5 TB * $0.023 = ~$115/month
- **Use Case:** Budget tracking

---

### GROUP 2: Query Performance (3)

#### **kpi_04_avg_query_time_ms**
- **Formula:** `AVG(execution_time_ms) from query execution logs`
- **Range:** >= 0 ms
- **Example:** Average query takes 2,500 ms (2.5 seconds)
- **Target:** < 5 seconds
- **Use Case:** Query optimization

#### **kpi_05_partition_elimination_rate_pct**
- **Formula:** `(partitions_pruned / total_partitions) * 100`
- **Example:** Query scans 5 of 20 partitions → (5/20)*100 = 25% elimination
- **Note:** "Elimination rate" = percentage eliminated by partition pruning
- **Target:** > 80% (most partitions skipped)
- **Use Case:** Partition effectiveness

#### **kpi_06_file_skipping_rate_pct**
- **Formula:** `(files_skipped / total_files) * 100`
- **Example:** Z-ORDER allows skipping 70% of files
- **Target:** > 70% (most files skipped)
- **Use Case:** Clustering effectiveness

---

### GROUP 3: Cost Summary (2)

#### **kpi_07_monthly_total_cost**
- **Formula:**
  ```
  total_cost = storage_cost + compute_cost + transfer_cost
  
  WHERE:
  storage_cost = storage_gb * $0.023
  compute_cost = DBU * hours * $0.50 per DBU
  transfer_cost = data_transfer_gb * $0.01
  
  Example:
  storage = $115 (5 TB)
  compute = $500 (40 DBU * 25 hours)
  transfer = $50 (5 TB transferred)
  total = $665/month
  ```
- **Range:** >= 0
- **Use Case:** Budget control

#### **kpi_08_cost_per_query**
- **Formula:** `monthly_total_cost / total_queries_per_month`
- **Example:** $665 / 10,000 queries → $0.067 per query
- **Use Case:** Query cost benchmarking

---

## 📋 TABLE 7: Metadata Config (7+ KPIs)

### Purpose
Track pipeline configuration, health, and SLA compliance across all 16 notebooks.

### Hardcoded Configurations
- 7 Bronze ingestion notebooks
- 2 key Silver transformation notebooks
- 7 Gold analytics notebooks
- 1 Metadata tracking notebook

---

### CONFIG COLUMNS (12)

```
source_name:        "customers", "transactions", etc.
source_type:        "CSV", "Databricks", "API"
target_schema:      "bronze", "silver", "gold"
target_table:       "raw_customers", "customer_360", etc.
load_type:          "APPEND", "MERGE", "OVERWRITE"
frequency:          "Daily", "Hourly", "On-Demand"
cron_expression:    "0 2 * * *"  (Quartz format)
owner_email:        "data-team@company.com"
sla_minutes:        30 (Bronze), 50 (Silver), 15 (Gold)
dedup_required:     TRUE / FALSE
validation_rules:   "age>=18", "balance>=0"
status:             "ACTIVE", "PAUSED", "DEPRECATED"
```

---

### TRACKED PERFORMANCE METRICS (7+)

#### **kpi_estimated_rows**
- **Example:** Bronze customers expect 100 rows/day
- **Use Case:** Volume trending

#### **kpi_success_count_ytd**
- **Example:** 245 successful runs
- **Use Case:** Reliability tracking

#### **kpi_failure_count_ytd**
- **Example:** 2 failed runs
- **Use Case:** Error tracking

#### **kpi_avg_duration_seconds**
- **Example:** Bronze customers runs avg 45 seconds
- **Use Case:** Performance trending

#### **kpi_last_run_status**
- **Values:** SUCCESS | FAILED | RUNNING
- **Example:** SUCCESS (last run OK)
- **Use Case:** Current status

#### **kpi_last_run_timestamp**
- **Example:** 2026-07-18 02:15:00
- **Use Case:** Freshness check

#### **kpi_success_rate_pct**
- **Formula:** `(success_count / (success_count + failure_count)) * 100`
- **Example:** 245 / 247 → 99.2%
- **Target:** > 99%
- **Use Case:** SLA compliance dashboard

---

### PIPELINE CONFIGURATIONS

#### Bronze Layer (7)
```
1. customers    → APPEND, 30 min SLA, 100 rows/day
2. accounts     → APPEND, 30 min SLA, 500 rows/day
3. transactions → APPEND, 30 min SLA, 10,000 rows/day (HIGH VOLUME)
4. policies     → APPEND, 30 min SLA, 300 rows/day
5. claims       → APPEND, 30 min SLA, 600 rows/day
6. providers    → APPEND, 30 min SLA, 50 rows/day
7. events       → APPEND, 30 min SLA, 5,000 rows/day
```

#### Silver Layer (2 Examples)
```
8. customers    → MERGE, 50 min SLA (SCD Type 2)
9. transactions → OVERWRITE, 50 min SLA (HIGH VOLUME)
```

#### Gold Layer (7)
```
10. customer_360       → OVERWRITE, 15 min SLA, 25 KPIs
11. fraud_detection    → OVERWRITE, 15 min SLA, 9 KPIs
12. claims_risk        → OVERWRITE, 15 min SLA, 12 KPIs
13. compliance         → OVERWRITE/APPEND, 15 min SLA, 8 KPIs
14. data_quality       → APPEND, 15 min SLA, 10 KPIs
15. cost_optimization  → APPEND, 15 min SLA, 8 KPIs
16. metadata_config    → OVERWRITE, 15 min SLA, 7+ KPIs
```

---

## 📊 SUMMARY TABLE

| Layer | Table | KPIs | Purpose | Write Mode |
|-------|-------|------|---------|------------|
| Gold | Customer 360 | 25 | 360° customer view | OVERWRITE |
| Gold | Fraud Detection | 9 | Fraud scoring | OVERWRITE |
| Gold | Claims Risk | 12 | Claims assessment | OVERWRITE |
| Gold | Compliance | 8 | Regulatory tracking | OVERWRITE/APPEND |
| Gold | Data Quality | 10 | Quality assurance | APPEND |
| Gold | Cost Optimization | 8 | Cost tracking | APPEND |
| Gold | Metadata Config | 7+ | Pipeline health | OVERWRITE |
| | | **79+** | **Analytics Ready** | |

---

## 🎯 Quick Reference by Use Case

### Customer Segmentation
- kpi_02_lifecycle_stage (New/Active/Established/At_Risk)
- kpi_06_total_account_balance (wealth)
- kpi_24_product_diversity (products)

### Risk Management
- kpi_20_risk_score (overall risk)
- kpi_16_claim_to_premium_ratio (claims risk)
- kpi_09_fraud_probability (fraud risk)
- kpi_07_compliance_risk_level (compliance risk)

### Fraud Prevention
- kpi_09_fraud_probability (transaction-level)
- kpi_02_velocity_score (rate anomaly)
- kpi_04_amount_deviation_score (amount anomaly)
- kpi_07_geographic_anomaly_score (location anomaly)

### Compliance & Regulatory
- kpi_21_kyc_status (verification status)
- kpi_04_sar_filed_ytd (suspicious activity)
- kpi_06_compliance_score (overall compliance)

### Operational Excellence
- kpi_06_quality_score (data quality)
- kpi_05_data_staleness_hours (freshness)
- kpi_07_monthly_total_cost (cost control)

---

**All 79+ KPIs documented and ready for implementation!** 🚀