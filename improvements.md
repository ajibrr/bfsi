# Production Readiness Improvements (Audit)

## Honest Status

The project is a prototype. Many features are documented but not implemented in code. Tests are placeholders. Several notebooks contain duplicate or dead code.

---

## 1. Data Ingestion (Bronze)

- **Incremental loading is missing.**
  Why: Bronze uses append with no high-water mark, so re-running a job duplicates rows and wastes compute.
- **CDC is missing.**
  Why: Source updates and deletes are never captured, so silver and gold data drift from source.
- **Ingestion validation is weak.**
  Why: Only basic schema checks exist. Missing file counts, row counts, and schema drift alerts allow bad data to pass.
- **No Parquet files are stored.**
  Why: Bronze writes Delta only. Parquet is only a supported read format, so the claim of Parquet support is not real.
- **No retry or alerting.**
  Why: A failed ingestion job stops silently. No one is notified.
- **No idempotency.**
  Why: Re-running ingestion duplicates rows because there is no dedup or upsert logic.
- **Hardcoded paths and source systems.**
  Why: Notebooks embed paths and system names. This breaks across environments.

## 2. Data Transformation (Silver)

- **SCD Type 2 is not implemented.**
  Why: `silver.customers` uses overwrite mode and has no is_current, effective_date, or end_date columns. Docs describe it, but code does not create it.
- **Late arriving data is not handled.**
  Why: No watermarks or reprocessing exist. Late records corrupt aggregates and reports.
- **No normalization.**
  Why: customer_id is copied into transactions and policies. This denormalization causes update anomalies.
- **No idempotent writes.**
  Why: Silver uses overwrite, which loses history and breaks reruns.
- **No reconciliation.**
  Why: `reconciliation.py` is a stub. Bronze and silver counts are never compared.
- **Non-deterministic deduplication.**
  Why: `dropDuplicates` has no ordering, so which row survives is random.
- **Hardcoded validation thresholds.**
  Why: Age and KYC rules use fixed values. They cannot change per environment or business rule.

## 3. Data Modelling (Gold)

- **No dimensional model.**
  Why: Gold has wide KPI tables with no fact or dimension tables and no star schema. Queries are slow and hard to maintain.
- **No surrogate keys or conformed dimensions.**
  Why: Natural keys are used everywhere. History and joins become fragile.
- **No incremental aggregates.**
  Why: Gold overwrites full tables each run. This wastes compute and time.
- **Broken notebook: `01_customer_360.py`.**
  Why: The file contains two conflicting blocks of code. It will fail if run as-is.
- **Missing column dependency.**
  Why: Gold filters on `is_current`, but silver never creates that column. The pipeline will error.

## 4. Quarantine Data

- **Quarantine is overwritten each run.**
  Why: No history of past quarantine decisions is kept.
- **No review workflow.**
  Why: There is no review status, reviewer, or resolution tracking.
- **No re-scoring.**
  Why: When source data changes, old scores are not updated.
- **No audit trail.**
  Why: Only score columns exist. There is no record of who decided what.
- **No retention or archival policy.**
  Why: Old quarantine records grow without limit and cost storage.
- **No alerting on volume spikes.**
  Why: A sudden rise in quarantined records goes unnoticed.
- **Dead rules.**
  Why: Some rules reference columns that never exist in silver.customers, so they always score 0 and give false confidence.

## 5. Quality & Operations

- **Tests are placeholders.**
  Why: All test files contain `assert True`. No real logic is tested.
- **No CI/CD.**
  Why: Notebooks and config are not validated before deploy.
- **No environment config.**
  Why: Catalog names are hardcoded. Dev, test, and prod cannot be separated.
- **No secrets management.**
  Why: Paths and table names are hardcoded. Credentials are not secured.
- **Weak lineage and metadata.**
  Why: Audit logs exist but do not track column-level lineage or data freshness.
- **Large logging module.**
  Why: `logging_framework.py` mixes schema creation with helper code. It is hard to maintain.
- **No backup or disaster recovery.**
  Why: There are no restore procedures implemented, only docs.
- **No automated OPTIMIZE or VACUUM.**
  Why: Table maintenance is manual and often skipped.
- **No monitoring dashboards.**
  Why: Dashboards exist but are not wired to real metrics.
- **Runbooks not connected to alerts.**
  Why: Incident response docs exist but are not triggered by monitoring.

## 6. Security & Privacy

- **No PII masking.**
  Why: Customer names, emails, phones, and account numbers are stored in plain text. Sensitive data is exposed to anyone with table access.
- **No password or secret protection.**
  Why: Credentials and tokens are hardcoded or stored in plain config. This risks leaks and unauthorized access.
- **No column-level access control.**
  Why: All users can read all columns. There is no row or column security.
- **No data encryption at rest beyond platform defaults.**
  Why: Sensitive columns are not encrypted or tokenized before storage.

## 7. Data Generator (Implemented)

- Command-line arguments added.
- Reproducible seed added.
- Streaming writes added for high-volume tables.
- Quarantine indicator validation added.
- Unit test added in tests/test_real_bad_generator.py.

## Recommended Priority

Build a reliable end-to-end pipeline first, then improve its governance and operational maturity.

### 1. What I would change in your priorities

| Current recommendation | My assessment | What I recommend |
|---|---|---|
| Idempotency and incremental loading | Critical | Keep first |
| CDC handling | High | After incremental ingestion |
| Retry and alerting | High | Move earlier |
| SCD Type 2 | High | Keep, after ingestion is reliable |
| Late-arriving data | High | Keep |
| Normalization | Reconsider | Don't blindly normalize facts |
| Deterministic deduplication | High | Move earlier in Silver |
| Fix broken notebooks | Critical | Move to the very beginning |
| Dimensional modelling | High | Keep |
| Incremental aggregates | Medium | After Gold model is correct |
| Quarantine review and audit | High | Keep, especially for regulated data |
| Real tests | Critical | Move to the beginning |
| CI/CD | Medium | After tests and environment configuration |
| PII masking and access control | Critical | Move much earlier |
| OPTIMIZE and VACUUM | Medium | Later |
| Data generator | Completed | No immediate work needed |

### 2. My recommended implementation order

I would organize the work into six phases.

#### Phase 1 - Must fix first
Make the existing pipeline runnable and testable

1. Fix broken notebooks and missing columns.
2. Replace placeholder tests with real tests.
3. Fix dead quarantine rules.
4. Add environment configuration.
5. Protect secrets and credentials.

#### Phase 2 - Data reliability
Make ingestion reliable

6. Implement idempotent ingestion.
7. Implement incremental loading using a watermark or source-specific mechanism.
8. Add deterministic deduplication.
9. Add ingestion validation and reconciliation.
10. Add retry mechanisms and failure notifications.

#### Phase 3 - Historical data management
Handle changes correctly

11. Implement CDC where the source supports it.
12. Implement SCD Type 2 for customers.
13. Handle late-arriving records.
14. Make Silver writes idempotent.

#### Phase 4 - Analytics modelling
Build a proper Gold layer

15. Implement fact and dimension tables.
16. Introduce surrogate keys and conformed dimensions where appropriate.
17. Implement incremental Gold aggregates.
18. Validate Gold-to-Silver dependencies.

#### Phase 5 - Governance and security
Make data access and quarantine auditable

19. Implement PII masking.
20. Implement row and column-level access controls.
21. Add quarantine history and audit trails.
22. Add quarantine review and resolution workflow.
23. Add re-scoring and retention policies.

#### Phase 6 - Production operations
Improve deployment and maintenance

24. Implement CI/CD.
25. Automate monitoring dashboards and alerts.
26. Automate OPTIMIZE and VACUUM with safe retention settings.
27. Implement backup, restore and disaster recovery procedures.
28. Add freshness, lineage and operational metrics.

### 3. Three technical corrections to the audit

These are important because I wouldn't want you implementing something incorrectly.

#### A. Parquet support is not missing just because Bronze writes Delta.

Delta Lake stores data files in Parquet format and maintains a transaction log. Writing Delta is not a limitation or a missing production feature.

Your recommendation should be:
- Keep Delta as the default Bronze storage format.
- Support reading Parquet source files.
- Only write plain Parquet when an external integration requires it.

#### B. Normalization is not necessarily required in Silver.

Your audit says: customer_id is copied into transactions and policies. This denormalization causes update anomalies.

This is not necessarily a problem.

In a dimensional warehouse, a transaction fact table normally contains customer keys, product keys, date keys, and other foreign keys.

A better design is:
- Silver: clean and standardize source entities while preserving necessary relationships.
- Gold: use fact and dimension tables with appropriate keys.
- Avoid unnecessarily repeating descriptive customer attributes in fact tables.

#### C. Encryption and PII protection need more precise requirements.

Don't automatically encrypt every sensitive column yourself.

Use:
- Platform encryption at rest and in transit.
- Unity Catalog permissions.
- Dynamic views or column masks for sensitive columns.
- Tokenization or encryption for fields requiring additional protection.
- Secret scopes or an approved secrets-management solution for credentials.

The required controls depend on your organization's security and compliance requirements.

### 4. My recommended first milestone

Don't attempt all 28 improvements immediately.

Your first milestone should be:

End-to-end reliable Bronze to Silver to Gold pipeline
- [ ] Pipeline runs successfully from beginning to end
- [ ] Silver is idempotent
- [ ] Gold produces consistent results
- [ ] Basic tests exist for critical transformations

Then move on to governance, security, and operational maturity.

