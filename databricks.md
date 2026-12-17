# Databricks Project Structure

This file mirrors the repository folder structure for use in Databricks.

```
.
├── config/
│   ├── cluster_config.json
│   ├── column_mappings.yaml
│   ├── job_config.json
│   └── quality_rules.yaml
├── data/
│   └── raw/
│       ├── real_bad_generator.py
│       ├── qarantine.py
│       ├── updated_generator_data.py
│       └── quarantine_rules.md
├── notebooks/
│   ├── 01_setup/
│   │   ├── 01_create_catalogs.py
│   │   ├── 02_create_schemas.py
│   │   └── 03_mount_storage.py
│   ├── 02_bronze/
│   │   ├── 01_ingest_customers_refactored.py
│   │   ├── 02_ingest_accounts_refactored.py
│   │   ├── 03_ingest_transactions_refactored.py
│   │   ├── 04_ingest_policies_refactored.py
│   │   ├── 05_ingest_claims_refactored.py
│   │   ├── 06_ingest_providers_refactored.py
│   │   └── 07_ingest_events_refactored.py
│   ├── 03_silver/
│   │   ├── 01_transform_customers_refactored.py
│   │   ├── 02_transform_accounts_refactored.py
│   │   ├── 03_transform_transactions_refactored.py
│   │   ├── 04_transform_policies_refactored.py
│   │   ├── 05_transform_claims_refactored.py
│   │   ├── 06_transform_providers_refactored.py
│   │   └── 07_transform_events_refactored.py
│   ├── 04_gold/
│   │   ├── 01_customer_360.py
│   │   ├── 02_fraud_detection.py
│   │   ├── 03_claims_risk_analysis.py
│   │   ├── 04_compliance_reporting.py
│   │   ├── 05_data_quality_metrics.py
│   │   ├── 06_cost_optimization.py
│   │   ├── 07_metadata_config.py
│   │   └── 08_customer_quarantine.py
│   └── 05_utilities/
│       ├── logging_framework.py
│       └── reconciliation.py
├── tests/
├── documentation/
├── improvements.md
├── generator.md
└── README.md
```

## Run Order in Databricks

1. notebooks/01_setup/
2. notebooks/02_bronze/
3. notebooks/03_silver/
4. notebooks/04_gold/
5. notebooks/05_utilities/

Run all notebooks inside each folder in numeric order.