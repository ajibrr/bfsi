# Silver Layer - Refactored Template

## Overview
ALL Silver layer files follow this pattern:

```
1. Read from bronze.raw_* (raw, unvalidated data)
2. Data cleaning (trim, standardize, normalize)
3. Data validation (ALL business rules)
4. Deduplication
5. Quarantine separation:
   - Valid records → silver.* (analytics-ready)
   - Invalid records → silver.QUARANTINE.* (for review)
6. Referential integrity checks
7. Write both tables
8. Return comprehensive summary
```

## Standard Structure

```python
# 1. CONFIG
SilverConfig with validation thresholds

# 2. READ BRONZE
df = spark.table(config.bronze_table)

# 3. CLEAN
def clean_data(df) - trim, lowercase, standardize

# 4. DEDUPLICATE
def deduplicate(df, key) - remove duplicates by key

# 5. VALIDATE
def validate_critical_nulls()
def validate_amount()
def validate_type_enum()
def validate_date_logic()
def validate_referential_integrity() - FK checks

# 6. SEPARATE
def identify_quarantine_records() - any rule failure
def get_valid_records() - all rules pass

# 7. WRITE
Write valid to silver.* (OVERWRITE)
Write invalid to silver.QUARANTINE.* (APPEND)

# 8. SUMMARY
Return detailed metrics
```

## Validation Rules by Entity

### Customers
- Critical nulls: customer_id, first_name, last_name
- Age: 18-120 years
- KYC status: ['Verified', 'Pending', 'Rejected']

### Accounts
- Critical nulls: account_id, customer_id
- Balance: >= 0
- Account type: ['Checking', 'Savings', 'Money Market']
- Status: ['Active', 'Inactive', 'Closed']
- opened_date: not in future

### Transactions
- Critical nulls: transaction_id, account_id, customer_id
- Amount: > 0
- Type: ['Debit', 'Credit']
- transaction_date: not in future

### Policies
- Critical nulls: policy_id, customer_id
- Premium: > 0
- Type: ['Life', 'Health', 'Auto', 'Home']
- Status: ['Active', 'Inactive', 'Lapsed']
- start_date: not in future
- end_date >= start_date (or null)

### Claims
- Critical nulls: claim_id, policy_id, customer_id
- Amount: > 0
- Status: in valid list
- claim_date: not in future

### Providers
- Critical nulls: provider_id, provider_name
- Type: in valid list
- Risk rating: in valid list

### Events
- Critical nulls: event_id, entity_id, event_timestamp
- Type: in valid list
- Entity type: in valid list
- Timestamp: not in future

## Validation Location Reference

| Task | Bronze | Silver | Gold |
|------|--------|--------|------|
| Schema check | ✅ | ❌ | ❌ |
| Data cleaning | ❌ | ✅ | ❌ |
| Deduplication | ❌ | ✅ | ❌ |
| NULL validation | ❌ | ✅ | ❌ |
| Type/enum validation | ❌ | ✅ | ❌ |
| Amount/range checks | ❌ | ✅ | ❌ |
| Date logic | ❌ | ✅ | ❌ |
| FK validation | ❌ | ✅ | ❌ |
| Quarantine split | ❌ | ✅ | ❌ |
| Business logic | ❌ | ❌ | ✅ |
| Quality monitoring | ❌ | ❌ | ✅ |

## Implementation Notes

1. **Deduplication**: Keep latest by load_timestamp
2. **Quarantine**: Add columns:
   - quarantine_reason = "VALIDATION_FAILED"
   - quarantine_timestamp
   - quarantine_status = "PENDING_REVIEW"
3. **Write Mode**: OVERWRITE (Silver = current state snapshot)
4. **Partitioning**: By load_date
5. **Performance**: Use Z-ORDER for key columns on large tables
6. **Referential Integrity**: Check FK values exist in parent tables (Bronze)

## Testing Quarantine

```sql
-- View quarantine records
SELECT * FROM silver.QUARANTINE.customers
WHERE load_date = CURRENT_DATE()
ORDER BY quarantine_timestamp DESC;

-- Quality metrics
SELECT 
  load_date,
  COUNT(*) as total_records,
  (SELECT COUNT(*) FROM silver.customers WHERE load_date = CURRENT_DATE()) as valid,
  COUNT(*) - (SELECT COUNT(*) FROM silver.customers WHERE load_date = CURRENT_DATE()) as quarantine
FROM silver.QUARANTINE.customers
GROUP BY load_date;
```
