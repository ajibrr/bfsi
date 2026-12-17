# Bronze Layer - Refactored Template

## Overview
All Bronze layer files follow this simplified pattern:

```
1. Read source data (CSV/JSON/Parquet)
2. Validate schema (columns exist, types match)
3. Add metadata:
   - load_timestamp
   - source_system
   - source_file_format
   - load_date (partition)
4. Write to bronze.raw_* (immutable)
5. Return simple summary
```

## Standard Structure

```python
# 1. SETUP & CONFIG
import libraries
configure widgets
create BronzeConfig

# 2. SCHEMA
Define StructType (expected schema)

# 3. FORMAT DETECTION
detect_format_strict()
read_source()

# 4. METADATA
add_metadata() - timestamp, system, format, date

# 5. WRITE
Create schema if not exists
Write Delta table (APPEND mode, partitioned by load_date)

# 6. SUMMARY
Return: records_read, records_written, status
```

## Key Principles

✅ **BRONZE LAYER**
- Read raw data
- Add metadata only (NO transformations)
- Schema validation (NO business rule validation)
- Immutable archive
- Write to bronze.raw_*

❌ **NOT in Bronze**
- Data cleaning (trim, lowercase, etc.)
- Business rule validation (nulls, types, ranges)
- Deduplication
- Data quality checks
- Joins

✅ **ALL VALIDATION HAPPENS IN SILVER**

## File Implementation Pattern

### 03_ingest_transactions.py
```python
# Simplified with coalesce for performance
enriched_df.coalesce(100).write...
```

### 04_ingest_policies.py
### 05_ingest_claims.py
### 06_ingest_providers.py
### 07_ingest_events.py (APPEND-ONLY immutable log)

All follow same pattern - minimal processing, maximum immutability.

## Migration Path

1. Replace each `0X_ingest_*.py` with refactored version
2. Test bronze layer independently
3. Add full validation to silver transform files
4. Update files_workflow.md
5. Test end-to-end

## Validation Location Reference

| Rule | Bronze | Silver |
|------|--------|--------|
| Schema check | ✅ | ❌ |
| Column exists | ✅ | ❌ |
| Data type match | ✅ | ❌ |
| NULL check | ❌ | ✅ |
| Type enum validation | ❌ | ✅ |
| Amount > 0 | ❌ | ✅ |
| Date logic | ❌ | ✅ |
| Deduplication | ❌ | ✅ |
| Referential integrity | ❌ | ✅ |
