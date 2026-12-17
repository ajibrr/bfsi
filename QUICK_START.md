# BFSI Medallion Architecture - Quick Start Guide

## 🚀 5-Minute Setup

### 1. Prerequisites
- Databricks workspace access
- SQL and Python enabled
- Delta Lake support
- 2+ node cluster

### 2. Create Schemas
```sql
CREATE CATALOG IF NOT EXISTS bfsi_catalog;
CREATE SCHEMA IF NOT EXISTS bfsi_catalog.bronze;
CREATE SCHEMA IF NOT EXISTS bfsi_catalog.silver;
CREATE SCHEMA IF NOT EXISTS bfsi_catalog.gold;
CREATE SCHEMA IF NOT EXISTS bfsi_catalog.audit;
```

### 3. Upload Notebooks
```bash
# Clone or upload to Databricks
/Workspace/Users/<username>/bfsi-databricks-project/
```

### 4. Configure Paths
Update in each notebook:
- `source_path`: `/data/raw/customers/` → your actual path
- `read_date`: (optional) YYYYMMDD format for specific dates

### 5. Run Pipeline

**Option A: Run All Layers (Recommended)**
```python
# Bronze Layer (parallel, ~12 min)
%run ./notebooks/02_bronze/01_ingest_customers_refactored
%run ./notebooks/02_bronze/02_ingest_accounts_refactored
... (continue for 03-07)

# Silver Layer (parallel, ~20 min)
%run ./notebooks/03_silver/01_transform_customers_refactored
... (continue for 02-07)

# Gold Layer (parallel, ~15 min)
%run ./notebooks/05_gold/01_customer_360
... (continue for 02-08)
```

**Option B: Scheduled Job**
```yaml
name: "BFSI Daily Pipeline"
schedule: "0 2 * * *"  # 2 AM daily
tasks:
  - notebook_path: "/Workspace/Users/<user>/bfsi-databricks-project/notebooks/02_bronze/01_ingest_customers_refactored"
    timeout_seconds: 3600
  ... (add all other notebooks)
```

---

## 📊 Verify Success

```sql
-- Check Bronze
SELECT COUNT(*) as customer_count FROM bronze.raw_customers 
WHERE load_date = CURRENT_DATE();

-- Check Silver Quality
SELECT 
  COUNT(*) as total,
  COUNT(CASE WHEN is_valid THEN 1 END) as valid,
  ROUND(100.0 * COUNT(CASE WHEN is_valid THEN 1 END) / COUNT(*), 2) as quality_pct
FROM silver.customers
WHERE load_date = CURRENT_DATE();

-- Check Gold KPIs
SELECT COUNT(*) as kpi_count FROM gold.customer_360_master 
WHERE load_date = CURRENT_DATE();

-- Check Audit Log
SELECT notebook_path, status, COUNT(*) 
FROM bfsi_catalog.audit.pipeline_logs
WHERE DATE(start_time) = CURRENT_DATE()
GROUP BY notebook_path, status;
```

---

## 🔑 Key Concepts

### Bronze Layer (Raw)
- **Immutable archive** of raw data
- Read-only transformations: metadata, schema check
- **NO business validation**
- Partitioned by `load_date`

### Silver Layer (Clean)
- **ALL business validation** (10-15 rules per entity)
- Deduplication, cleaning, SCD Type 2
- Split into **valid** and **quarantine** tables
- Audit trail for failed records

### Gold Layer (Analytics)
- **111 KPIs** across 8 analytics tables
- Customer 360 (25 KPIs)
- Account Health (15 KPIs)
- Policy Analytics (18 KPIs)
- Fraud Detection (16 KPIs)
- Claims Analysis (12 KPIs)
- Compliance (15 KPIs)
- Segmentation (20 KPIs)

---

## 📁 File Patterns

### Date-Aware Ingestion
```
Source files:
  /data/raw/customers/customers_20260718.csv
  /data/raw/customers/customers_20260718_v2.csv

Bronze reading:
  file_pattern = config.get_file_pattern()
  # Automatically generates: customers_20260718*.csv
  # Reads both files together
```

### Supported Formats
- CSV
- JSON  
- Parquet
- Auto-detected or explicit

---

## 🛡️ Edge Cases Handled

✅ **Multiple files per date** → Wildcard reads both
✅ **Missing file** → Raises clear error
✅ **Format ambiguity** → Requires explicit specification
✅ **High volume** → Coalesce partitioning
✅ **Duplicates** → SCD Type 2 & dedup logic
✅ **Invalid data** → Quarantine with audit trail
✅ **Schema mismatch** → Validation error caught

---

## 🔍 Monitoring

### Execution Metrics
```sql
SELECT 
  notebook_path,
  COUNT(*) as runs,
  ROUND(AVG(CAST(end_time - start_time AS LONG)) / 60, 2) as avg_duration_min,
  SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) as successes
FROM bfsi_catalog.audit.pipeline_logs
WHERE DATE(start_time) >= CURRENT_DATE() - 7
GROUP BY notebook_path
ORDER BY avg_duration_min DESC;
```

### Data Quality
```sql
-- Quarantine Analysis
SELECT 
  quarantine_reason,
  COUNT(*) as count,
  ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) as pct
FROM silver.QUARANTINE.customers
WHERE DATE(quarantine_timestamp) >= CURRENT_DATE() - 1
GROUP BY quarantine_reason
ORDER BY count DESC;
```

### Audit Log
All notebooks log to: `bfsi_catalog.audit.pipeline_logs`

Tracks:
- Start/end times
- Records processed
- Errors & warnings
- Execution status
- Job duration

---

## 🐛 Troubleshooting

| Issue | Solution |
|-------|----------|
| `FileNotFoundError` | Check source path and file naming format |
| `Schema mismatch` | Verify column names/types in source |
| `High quarantine rate` | Investigate data quality, review rules |
| `Job timeout` | Increase cluster memory or workers |
| `Duplicate key error` | Review deduplication logic in Silver |
| `Out of memory` | Reduce coalesce partitions |

### Debug Mode
```python
# Enable verbose output
spark.conf.set("spark.databricks.delta.verbose", "true")
spark.conf.set("spark.sql.shuffle.partitions", "10")

# Test on small sample
df = spark.read.csv("path/to/file.csv", limit=100)
```

---

## 📈 Performance Tips

1. **Use partition pruning**: Always filter by `load_date`
2. **Coalesce high-volume**: Transactions use `coalesce(100)`
3. **Reference tables**: No partitioning for small tables (<10MB)
4. **Cluster size**: 2-4 nodes (16GB RAM each) for typical workload
5. **Delta optimization**: Let Delta handle optimization

---

## 🔐 Best Practices

✅ **Immutable Bronze**: Never update/delete raw data
✅ **Centralized Validation**: All rules in Silver layer
✅ **Audit Everything**: Log all transformations
✅ **Quarantine Invalid**: Track bad data separately
✅ **Version History**: SCD Type 2 for slowly changing data
✅ **Partition Wisely**: Bronze/Silver partitioned by date
✅ **Monitor Quality**: Daily quarantine analysis

---

## 📚 Documentation

- **README.md** - Complete architecture guide
- **ARCHITECTURE_DIAGRAM.svg** - Visual flow diagram
- **uml_clean.uml** - PlantUML diagram
- **medallion_architecture.mmd** - Mermaid diagram
- **camunda/PROCESS_FLOW_REFERENCE.md** - Orchestration guide

---

## ❓ FAQ

**Q: Can I run Bronze and Silver in parallel?**
A: No, Silver depends on Bronze output. Run Bronze → Silver → Gold sequentially, but within each layer, all 7 entities run in parallel.

**Q: What if a file is missing?**
A: Job fails with clear error. Implement retry logic in orchestrator (Airflow/Camunda).

**Q: How do I handle SCD Type 2?**
A: Automatic in Silver customer transformation. Use `is_current` and `end_date` columns.

**Q: Can I re-ingest historical data?**
A: Yes, use `read_date` widget. Set date to historical value, e.g., "20260101".

**Q: How do I fix quarantine records?**
A: Review in Silver quarantine tables, fix source data, re-run ingestion.

**Q: What's the retention policy?**
A: Bronze: 2+ years (immutable), Silver: 1+ year, Gold: 90+ days (configurable).

---

## 🚀 Next Steps

1. ✅ Set up schemas and paths
2. ✅ Run Bronze layer, verify data
3. ✅ Run Silver layer, check quality metrics
4. ✅ Run Gold layer, review KPIs
5. ✅ Set up scheduled job
6. ✅ Create dashboards from Gold tables
7. ✅ Monitor audit logs daily

---

## 📞 Support

For issues, check:
1. Logs in `bfsi_catalog.audit.pipeline_logs`
2. Quarantine tables in Silver layer
3. Error traces in notebook execution history
4. Documentation in README.md

---

**Version**: 2.0  
**Status**: ✅ Production Ready  
**Last Updated**: July 18, 2026
