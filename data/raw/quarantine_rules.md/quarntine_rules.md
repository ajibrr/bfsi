# Quarantine Rules for BFSI Databricks Project

**Version:** 1.0  
**Created:** 2026-07-18  
**Last Updated:** 2026-07-18

---

## Table of Contents

1. [Customer Quarantine Rules](#1-customer-quarantine-rules)
2. [Account Quarantine Rules](#2-account-quarantine-rules)
3. [Transaction Quarantine Rules](#3-transaction-quarantine-rules)
4. [Policy Quarantine Rules](#4-policy-quarantine-rules)
5. [Claims Quarantine Rules](#5-claims-quarantine-rules)
6. [Events Quarantine Rules](#6-events-quarantine-rules)
7. [Risk Scoring](#7-risk-scoring-methodology)

---

## 1. Customer Quarantine Rules

**Table:** `bfsi_catalog.silver.customers`  
**Quarantine Threshold:** ≥ 40 points  
**Total Rules:** 10

### Rule 1: High-Risk Country
- **Condition:** `country IN ('RU', 'CN', 'IR', 'KP', 'SY', 'VE', 'CU', 'NK')`
- **Risk Points:** 25
- **Severity:** HIGH
- **Description:** Customer is from a high-risk or sanctions country (OFAC list)
- **Action:** Review customer documentation, verify source of funds

### Rule 2: Rejected KYC Status
- **Condition:** `kyc_status = 'Rejected'`
- **Risk Points:** 35
- **Severity:** CRITICAL
- **Description:** Customer failed KYC verification
- **Action:** Deny account opening, document reason, keep in quarantine

### Rule 3: Pending KYC Too Long
- **Condition:** `kyc_status = 'Pending' AND DATEDIFF(CURRENT_DATE, kyc_requested_date) > 30`
- **Risk Points:** 20
- **Severity:** MEDIUM
- **Description:** KYC verification has been pending for more than 30 days
- **Action:** Follow up with customer, request missing documents, set deadline

### Rule 4: High Risk Score
- **Condition:** `risk_score > 70`
- **Risk Points:** 30
- **Severity:** CRITICAL
- **Description:** Customer risk assessment score exceeds 70 (high risk)
- **Action:** Enhanced due diligence, ongoing monitoring, compliance review

### Rule 5: PEP (Politically Exposed Person) Flag
- **Condition:** `pep_flag = TRUE`
- **Risk Points:** 40
- **Severity:** CRITICAL
- **Description:** Customer identified as PEP
- **Action:** Enhanced screening, source of funds verification, escalate to compliance

### Rule 6: OFAC/Sanctions Match
- **Condition:** `sanctions_match = TRUE`
- **Risk Points:** 50
- **Severity:** CRITICAL
- **Description:** Customer matches OFAC or sanctions watchlist
- **Action:** IMMEDIATE FREEZE, block all transactions, escalate to law enforcement

### Rule 7: Invalid Email Address
- **Condition:** `email NOT LIKE '%@%.%' OR email IS NULL`
- **Risk Points:** 10
- **Severity:** LOW
- **Description:** Email format is invalid or missing
- **Action:** Request valid email address, re-verify contact information

### Rule 8: Suspicious Age (< 18 years)
- **Condition:** `DATEDIFF(YEAR, date_of_birth, CURRENT_DATE) < 18`
- **Risk Points:** 15
- **Severity:** MEDIUM
- **Description:** Customer age is less than 18 years old
- **Action:** Close account, verify identity documentation, contact customer

### Rule 9: Multiple KYC Rejections
- **Condition:** `kyc_rejection_count > 2`
- **Risk Points:** 25
- **Severity:** MEDIUM
- **Description:** Customer has had 3 or more KYC rejection attempts
- **Action:** Manual review, escalate to senior compliance officer

### Rule 10: Beneficial Owner Unknown/Undisclosed
- **Condition:** `beneficial_owner IS NULL OR beneficial_owner = ''`
- **Risk Points:** 20
- **Severity:** MEDIUM
- **Description:** Beneficial owner has not been disclosed
- **Action:** Request beneficial owner information, verify ultimate beneficial owner

---

## 2. Account Quarantine Rules

**Table:** `bfsi_catalog.silver.accounts`  
**Quarantine Threshold:** ≥ 40 points  
**Total Rules:** 10

### Rule 1: Frozen Account
- **Condition:** `status = 'Frozen'`
- **Risk Points:** 50
- **Severity:** CRITICAL
- **Description:** Account is frozen (locked)
- **Action:** Investigate reason, conduct immediate audit, notify customer

### Rule 2: Suspended Account
- **Condition:** `status = 'Suspended'`
- **Risk Points:** 40
- **Severity:** CRITICAL
- **Description:** Account is suspended pending investigation
- **Action:** Review suspension reason, complete investigation, notify customer

### Rule 3: High Account Risk Score
- **Condition:** `risk_score > 75`
- **Risk Points:** 30
- **Severity:** CRITICAL
- **Description:** Account risk score exceeds 75 (high risk)
- **Action:** Enhanced monitoring, transaction limits, escalate if needed

### Rule 4: Unusually Recent Account Opening
- **Condition:** `DATEDIFF(DAY, opened_date, CURRENT_DATE) < 7`
- **Risk Points:** 25
- **Severity:** MEDIUM
- **Description:** Account was opened less than 7 days ago
- **Action:** Monitor transactions closely, verify customer identity, check for rapid access

### Rule 5: Rapid Balance Change (500%+)
- **Condition:** `ABS(current_balance - previous_balance) / NULLIF(previous_balance, 0) > 5`
- **Risk Points:** 35
- **Severity:** CRITICAL
- **Description:** Account balance changed by 500% or more in last transaction
- **Action:** Investigate source/destination of funds, potential layering scheme

### Rule 6: Multiple Accounts Per Customer (10+)
- **Condition:** `account_count_per_customer > 10`
- **Risk Points:** 20
- **Severity:** MEDIUM
- **Description:** Customer has opened 10 or more accounts (structuring indicator)
- **Action:** Investigate account purpose, potential structuring scheme, consolidate if possible

### Rule 7: Invalid Account Number
- **Condition:** `account_number IS NULL OR LENGTH(account_number) < 4`
- **Risk Points:** 15
- **Severity:** MEDIUM
- **Description:** Account number is invalid or missing
- **Action:** Correct account information, verify account details

### Rule 8: Dormant Account with High Balance
- **Condition:** `DATEDIFF(DAY, last_activity_date, CURRENT_DATE) > 365 AND balance > 10000`
- **Risk Points:** 15
- **Severity:** MEDIUM
- **Description:** Account has had no activity for 1+ year but maintains high balance
- **Action:** Verify customer status, attempt customer contact, consider dormancy rules

### Rule 9: Account Risk Exceeds Customer Risk
- **Condition:** `account_risk_score > (customer_risk_score + 30)`
- **Risk Points:** 25
- **Severity:** CRITICAL
- **Description:** Account risk score significantly exceeds customer risk score
- **Action:** Investigate account activity, analyze transactions, review for fraud

### Rule 10: Negative Account Balance
- **Condition:** `balance < 0`
- **Risk Points:** 20
- **Severity:** MEDIUM
- **Description:** Account has negative balance (overdraft)
- **Action:** Follow up on overdraft, collect payment, review account limits

---

## 3. Transaction Quarantine Rules

**Table:** `bfsi_catalog.silver.transactions`  
**Quarantine Threshold:** ≥ 40 points  
**Total Rules:** 12

### Rule 1: Structuring Amount (Just Below Threshold)
- **Condition:** `amount IN (9999, 9999.99, 4999, 4999.99, 14999, 14999.99)`
- **Risk Points:** 40
- **Severity:** CRITICAL
- **Description:** Transaction amount is just below reporting thresholds (structuring)
- **Action:** File SAR, freeze account, investigate related transactions

### Rule 2: Round Dollar Amount
- **Condition:** `amount % 1000 = 0 AND amount > 5000`
- **Risk Points:** 25
- **Severity:** MEDIUM
- **Description:** Transaction is a round dollar amount (e.g., $10,000, $20,000)
- **Action:** Analyze pattern, check for multiple round transactions, investigate merchant

### Rule 3: Transfer to High-Risk Country
- **Condition:** `merchant_location IN ('RU', 'CN', 'IR', 'KP', 'SY', 'VE', 'CU', 'NK')`
- **Risk Points:** 35
- **Severity:** CRITICAL
- **Description:** Transfer to high-risk or sanctions country
- **Action:** Block transaction, file SAR, escalate to compliance

### Rule 4: Wire Transfer
- **Condition:** `merchant_name LIKE '%Wire%' OR merchant_name LIKE '%Transfer%'`
- **Risk Points:** 20
- **Severity:** MEDIUM
- **Description:** Wire transfer to unknown or unverified entity
- **Action:** Verify recipient, confirm transaction purpose, document transfer

### Rule 5: Excessive Debit Amount
- **Condition:** `amount > 50000 AND transaction_type = 'Debit'`
- **Risk Points:** 30
- **Severity:** CRITICAL
- **Description:** Unusually large debit transaction exceeding $50,000
- **Action:** Verify customer authorization, investigate purpose, document approval

### Rule 6: High Transaction Velocity
- **Condition:** `transaction_count_in_24h > 10`
- **Risk Points:** 30
- **Severity:** CRITICAL
- **Description:** More than 10 transactions in 24-hour period
- **Action:** Check for automated transfers, potential fraud ring, account compromise

### Rule 7: Rapid Deposit-Withdrawal Pattern
- **Condition:** `deposit_then_withdrawal_within_1h = TRUE`
- **Risk Points:** 40
- **Severity:** CRITICAL
- **Description:** Deposit followed by withdrawal within 1 hour (layering)
- **Action:** File SAR, freeze related accounts, investigate circular flow

### Rule 8: Circular Money Flow
- **Condition:** `to_account_same_as_from_account_previous_30days = TRUE`
- **Risk Points:** 35
- **Severity:** CRITICAL
- **Description:** Money sent to account that sent money back in past 30 days
- **Action:** File SAR, investigate circular scheme, freeze accounts

### Rule 9: Future Transaction Date
- **Condition:** `transaction_date > CURRENT_DATE`
- **Risk Points:** 50
- **Severity:** CRITICAL
- **Description:** Transaction date is in the future (data error or fraud)
- **Action:** Cancel transaction, investigate data integrity, verify timestamp

### Rule 10: High-Risk Merchant Category
- **Condition:** `merchant_category IN ('Cryptocurrency', 'Money Exchange', 'Offshore Bank', 'Unregulated')`
- **Risk Points:** 35
- **Severity:** CRITICAL
- **Description:** Transaction with high-risk merchant category
- **Action:** Enhanced monitoring, investigate merchant, collect source of funds doc

### Rule 11: Currency Mismatch
- **Condition:** `transaction_currency != account_currency`
- **Risk Points:** 15
- **Severity:** MEDIUM
- **Description:** Transaction in different currency than account currency
- **Action:** Verify currency conversion, check exchange rates, document conversion

### Rule 12: Unknown or Missing Merchant
- **Condition:** `merchant_name IS NULL OR merchant_name = ''`
- **Risk Points:** 10
- **Severity:** LOW
- **Description:** Merchant name is unknown or missing
- **Action:** Request transaction details, correct merchant information, re-analyze

---

## 4. Policy Quarantine Rules

**Table:** `bfsi_catalog.silver.policies`  
**Quarantine Threshold:** ≥ 40 points  
**Total Rules:** 10

### Rule 1: Suspended or Cancelled Policy
- **Condition:** `status IN ('Suspended', 'Cancelled')`
- **Risk Points:** 40
- **Severity:** CRITICAL
- **Description:** Policy has been suspended or cancelled
- **Action:** Review reason for suspension, contact customer, investigate claims

### Rule 2: Unusually Rapid Policy Approval
- **Condition:** `DATEDIFF(DAY, application_date, approval_date) < 1`
- **Risk Points:** 25
- **Severity:** MEDIUM
- **Description:** Policy was approved in less than 24 hours
- **Action:** Review underwriting process, verify documentation completeness

### Rule 3: Unusually High Coverage Amount
- **Condition:** `coverage_amount > 500000`
- **Risk Points:** 30
- **Severity:** CRITICAL
- **Description:** Coverage amount exceeds $500,000
- **Action:** Enhanced underwriting, verify need for coverage, assess risk

### Rule 4: Excessive Coverage-to-Premium Ratio
- **Condition:** `premium_amount > 0 AND (coverage_amount / premium_amount) > 100`
- **Risk Points:** 35
- **Severity:** CRITICAL
- **Description:** Coverage is 100x the premium amount (unusually generous)
- **Action:** Review pricing, verify coverage calculation, assess for moral hazard

### Rule 5: End Date Before Start Date
- **Condition:** `end_date < start_date`
- **Risk Points:** 45
- **Severity:** CRITICAL
- **Description:** Policy end date is before start date (data integrity issue)
- **Action:** Correct dates immediately, investigate data entry error, audit system

### Rule 6: Beneficiary Mismatch with Policyholder
- **Condition:** `beneficiary_id != customer_id AND beneficiary_id IS NOT NULL`
- **Risk Points:** 30
- **Severity:** CRITICAL
- **Description:** Beneficiary is not the policyholder
- **Action:** Verify beneficiary relationship, document relationship, assess fraud risk

### Rule 7: Recent Beneficiary Change Before Claim
- **Condition:** `DATEDIFF(DAY, beneficiary_change_date, CURRENT_DATE) < 30 AND claim_submitted = TRUE`
- **Risk Points:** 40
- **Severity:** CRITICAL
- **Description:** Beneficiary was changed less than 30 days before claim filed
- **Action:** Deny claim, investigate, file SAR if fraud suspected

### Rule 8: Recently Lapsed Policy
- **Condition:** `status = 'Lapsed' AND DATEDIFF(DAY, lapsed_date, CURRENT_DATE) < 30`
- **Risk Points:** 25
- **Severity:** MEDIUM
- **Description:** Policy lapsed within last 30 days
- **Action:** Verify lapse reason, check for claims after lapse, follow up payment

### Rule 9: High Policy Risk Score
- **Condition:** `risk_score > 75`
- **Risk Points:** 30
- **Severity:** CRITICAL
- **Description:** Policy risk score exceeds 75
- **Action:** Enhanced claims review, reduce coverage if possible, monitor closely

### Rule 10: Missing Required Documentation
- **Condition:** `required_documents_count < required_documents_expected`
- **Risk Points:** 20
- **Severity:** MEDIUM
- **Description:** Required policy documentation is missing
- **Action:** Request missing documents, set deadline for submission, consider denial

---

## 5. Claims Quarantine Rules

**Table:** `bfsi_catalog.silver.claims`  
**Quarantine Threshold:** ≥ 40 points  
**Total Rules:** 12

### Rule 1: Claim Denied or Rejected
- **Condition:** `claim_status IN ('Denied', 'Rejected')`
- **Risk Points:** 30
- **Severity:** MEDIUM
- **Description:** Claim has been denied or rejected
- **Action:** Document denial reason, notify claimant, maintain audit trail

### Rule 2: Claim Amount Exceeds Coverage
- **Condition:** `claim_amount > policy_coverage_amount`
- **Risk Points:** 40
- **Severity:** CRITICAL
- **Description:** Claim amount exceeds policy coverage limit
- **Action:** Deny claim, explain coverage limits, consider partial payment

### Rule 3: Claim Exceeds 100x Premium
- **Condition:** `claim_amount > (policy_premium * 100)`
- **Risk Points:** 35
- **Severity:** CRITICAL
- **Description:** Claim amount is 100+ times the annual premium (fraud indicator)
- **Action:** Deny claim, file SAR, investigate policyholder, refer to fraud unit

### Rule 4: Rapid Claim After Policy Start
- **Condition:** `DATEDIFF(DAY, policy_start_date, claim_date) < 30`
- **Risk Points:** 30
- **Severity:** CRITICAL
- **Description:** Claim filed within 30 days of policy start date
- **Action:** Detailed investigation, verify incident, assess for staged claim

### Rule 5: Claim After Policy Lapse
- **Condition:** `claim_date > policy_end_date`
- **Risk Points:** 45
- **Severity:** CRITICAL
- **Description:** Claim filed after policy has expired or lapsed
- **Action:** DENY CLAIM, no coverage after lapse, document denial

### Rule 6: Third-Party Claimant
- **Condition:** `claimant_id != policy_holder_id`
- **Risk Points:** 25
- **Severity:** MEDIUM
- **Description:** Claimant is not the policyholder
- **Action:** Verify relationship, obtain authorization, assess fraud risk

### Rule 7: Multiple Claims on Same Policy
- **Condition:** `claim_count_for_policy > 3`
- **Risk Points:** 30
- **Severity:** CRITICAL
- **Description:** Policy has 3 or more claims filed
- **Action:** Enhanced review, pattern analysis, assess for fraud scheme

### Rule 8: Excessive Claim Submission Delay
- **Condition:** `DATEDIFF(DAY, claim_date, submission_date) > 90`
- **Risk Points:** 15
- **Severity:** MEDIUM
- **Description:** Claim submitted more than 90 days after incident
- **Action:** Investigate delay reason, verify incident details, assess memory/details

### Rule 9: Inconsistent or Missing Documentation
- **Condition:** `medical_records_missing = TRUE OR police_report_mismatch = TRUE`
- **Risk Points:** 35
- **Severity:** CRITICAL
- **Description:** Supporting documentation is missing or inconsistent with claim
- **Action:** Request additional documentation, deny if not provided, investigate fraud

### Rule 10: Fraud Flag or High Fraud Score
- **Condition:** `fraud_flag = TRUE OR fraud_score > 70`
- **Risk Points:** 50
- **Severity:** CRITICAL
- **Description:** Claim has fraud indicators or fraud score exceeds 70
- **Action:** DENY CLAIM, file SAR, refer to law enforcement if applicable

### Rule 11: High Claim Amount
- **Condition:** `claim_amount > 100000`
- **Risk Points:** 20
- **Severity:** MEDIUM
- **Description:** Claim amount exceeds $100,000
- **Action:** Enhanced review, verify incident, assess for fraud indicators

### Rule 12: Claim Pattern Anomaly
- **Condition:** `claimant_previous_claims > 5 AND ABS(claim_amount - avg_previous_claim) > 50000`
- **Risk Points:** 30
- **Severity:** CRITICAL
- **Description:** Current claim significantly differs from claimant's history
- **Action:** Detailed investigation, verify incident details, assess legitimacy

---

## 6. Events Quarantine Rules

**Table:** `bfsi_catalog.silver.events`  
**Quarantine Threshold:** ≥ 40 points  
**Total Rules:** 10

### Rule 1: Escalation Event
- **Condition:** `event_type = 'Escalate' OR investigation_action LIKE '%Escalat%'`
- **Risk Points:** 25
- **Severity:** MEDIUM
- **Description:** Event indicates escalation of investigation
- **Action:** Review escalation reason, assign to senior investigator, expedite review

### Rule 2: Critical Severity Level
- **Condition:** `severity_level = 'CRITICAL'`
- **Risk Points:** 40
- **Severity:** CRITICAL
- **Description:** Event marked with CRITICAL severity level
- **Action:** IMMEDIATE attention, escalate to management, investigate immediately

### Rule 3: Rapid Multiple Events
- **Condition:** `event_count_in_1h > 5`
- **Risk Points:** 30
- **Severity:** CRITICAL
- **Description:** More than 5 events for same customer within 1 hour
- **Action:** Investigate suspicious activity, check for account compromise, freeze if needed

### Rule 4: Investigation Reopened
- **Condition:** `investigation_status = 'Reopened'`
- **Risk Points:** 35
- **Severity:** CRITICAL
- **Description:** Investigation has been reopened (likely new evidence)
- **Action:** Assign lead investigator, collect new evidence, escalate if needed

### Rule 5: Law Enforcement Involved
- **Condition:** `investigation_action LIKE '%Law Enforcement%' OR investigation_action LIKE '%Police%'`
- **Risk Points:** 50
- **Severity:** CRITICAL
- **Description:** Law enforcement has been involved in investigation
- **Action:** Coordinate with law enforcement, preserve all evidence, comply with requests

### Rule 6: Fraud Confirmed
- **Condition:** `investigation_action LIKE '%Fraud Confirmed%' OR investigation_action LIKE '%Fraud Detected%'`
- **Risk Points:** 45
- **Severity:** CRITICAL
- **Description:** Fraud has been confirmed during investigation
- **Action:** File SAR, notify customers if affected, pursue recovery, update risk profile

### Rule 7: Account Action Taken
- **Condition:** `investigation_action IN ('Account frozen', 'Account suspended', 'Account blocked')`
- **Risk Points:** 40
- **Severity:** CRITICAL
- **Description:** Significant action has been taken on customer account
- **Action:** Document action, notify customer, follow up on resolution timeline

### Rule 8: Policy Action Taken
- **Condition:** `investigation_action IN ('Policy cancelled', 'Policy suspended', 'Claim denied')`
- **Risk Points:** 35
- **Severity:** CRITICAL
- **Description:** Significant policy action has been taken
- **Action:** Document action, notify customer, process cancellation/denial properly

### Rule 9: Risk Score Increased Significantly
- **Condition:** `risk_score_after > 80 AND risk_score_after > (risk_score_before + 20)`
- **Risk Points:** 30
- **Severity:** CRITICAL
- **Description:** Risk score increased by 20+ points and now exceeds 80
- **Action:** Update customer risk profile, implement additional controls, escalate if needed

### Rule 10: Escalation Reason Documented
- **Condition:** `escalation_reason IS NOT NULL AND escalation_reason != ''`
- **Risk Points:** 20
- **Severity:** MEDIUM
- **Description:** Escalation reason has been documented
- **Action:** Review reason, assess validity, follow up on escalation

---

## 7. Risk Scoring Methodology

### Overview
Each rule assigns risk points based on severity. Records accumulate points across all applicable rules. When total score reaches or exceeds the threshold (40 points), the record is flagged for quarantine.

### Risk Point Categories

#### CRITICAL Severity (30-50 points)
- Sanctions/OFAC matches
- Rejected KYC
- Fraud confirmed
- Account frozen/blocked
- Claims exceeding coverage

#### HIGH Severity (20-35 points)
- High-risk countries
- Suspicious patterns
- Rapid account changes
- Multiple red flags

#### MEDIUM Severity (10-20 points)
- Pending KYC delays
- Recent account opening
- Missing documentation
- Unusual merchant categories

#### LOW Severity (5-10 points)
- Invalid email
- Unknown merchant
- Minor data inconsistencies

### Quarantine Decision Matrix

| Total Score | Decision | Action |
|-------------|----------|--------|
| < 20 | Clear | No action needed |
| 20-39 | Monitor | Continue monitoring, periodic review |
| 40-59 | Quarantine | Flag for review, enhanced due diligence |
| 60-79 | Escalate | Escalate to compliance, detailed investigation |
| 80+ | Critical | Immediate freeze/denial, escalate to law enforcement |

### Scoring Example

**Customer Analysis:**
- High-risk country: 25 points
- Rejected KYC: 35 points
- **Total: 60 points** → ESCALATE level (compliance review required)

**Transaction Analysis:**
- Structuring amount: 40 points
- High-risk merchant: 35 points
- **Total: 75 points** → CRITICAL level (file SAR, freeze account)

---

## Appendix A: High-Risk Countries