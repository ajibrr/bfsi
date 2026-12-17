# Raw CSV File Mapping for BFSI Project

## 📊 CSV Files Overview

Your `/data/raw/` folder should contain these 7 CSV files:

```
data/raw/
├── customers/
│   └── customers_YYYYMMDD.csv
├── accounts/
│   └── accounts_YYYYMMDD.csv
├── transactions/
│   └── transactions_YYYYMMDD.csv
├── policies/
│   └── policies_YYYYMMDD.csv
├── claims/
│   └── claims_YYYYMMDD.csv
├── providers/
│   └── providers_YYYYMMDD.csv
└── events/
    └── events_YYYYMMDD.csv
```

---

## 1️⃣ CUSTOMERS.CSV

**Purpose**: Master customer data for banking and insurance

**File Location**: `/data/raw/customers/customers_20260717.csv`

### Column Definitions

| Column Name | Data Type | Nullable | Description | Example |
|-------------|-----------|----------|-------------|---------|
| customer_id | STRING | NO | Unique customer identifier | C001234 |
| first_name | STRING | NO | Customer first name | John |
| last_name | STRING | NO | Customer last name | Smith |
| email | STRING | YES | Customer email address | john.smith@email.com |
| phone | STRING | YES | Customer phone number | +1-555-123-4567 |
| date_of_birth | DATE | NO | Customer DOB (format: YYYY-MM-DD) | 1985-06-15 |
| address | STRING | YES | Street address | 123 Main Street |
| city | STRING | YES | City name | New York |
| state | STRING | YES | State/Province code | NY |
| country | STRING | YES | Country code | US |
| kyc_status | STRING | YES | KYC verification status | Verified |

### Sample Data
```csv
customer_id,first_name,last_name,email,phone,date_of_birth,address,city,state,country,kyc_status
C001,John,Smith,john.smith@email.com,+1-555-0001,1985-06-15,123 Main St,New York,NY,US,Verified
C002,Jane,Doe,jane.doe@email.com,+1-555-0002,1990-03-22,456 Oak Ave,Los Angeles,CA,US,Verified
C003,Robert,Johnson,robert.j@email.com,+1-555-0003,1978-11-30,789 Pine Rd,Chicago,IL,US,Pending
C004,Sarah,Williams,sarah.w@email.com,+1-555-0004,1992-07-08,321 Elm St,Houston,TX,US,Verified
C005,Michael,Brown,michael.b@email.com,+1-555-0005,1988-01-14,654 Maple Dr,Phoenix,AZ,US,Rejected
```

### Validation Rules
- customer_id: Unique, not null
- date_of_birth: Age >= 18 years
- kyc_status: IN ('Verified', 'Pending', 'Rejected')
- email: Valid email format (if provided)

---

## 2️⃣ ACCOUNTS.CSV

**Purpose**: Banking account data owned by customers

**File Location**: `/data/raw/accounts/accounts_20260717.csv`

### Column Definitions

| Column Name | Data Type | Nullable | Description | Example |
|-------------|-----------|----------|-------------|---------|
| account_id | STRING | NO | Unique account identifier | A001001 |
| customer_id | STRING | NO | FK → customers.customer_id | C001 |
| account_type | STRING | NO | Type of account | Checking |
| account_number | STRING | NO | Account number (masked/encrypted in production) | ****1234 |
| balance | DECIMAL(15,2) | NO | Current account balance | 5250.75 |
| currency | STRING | NO | Currency code | USD |
| opened_date | DATE | NO | Account opening date (YYYY-MM-DD) | 2020-03-15 |
| status | STRING | NO | Account status | Active |

### Sample Data
```csv
account_id,customer_id,account_type,account_number,balance,currency,opened_date,status
A001001,C001,Checking,****1234,5250.75,USD,2020-03-15,Active
A001002,C001,Savings,****5678,12500.00,USD,2019-06-20,Active
A002001,C002,Checking,****9012,3200.50,USD,2021-01-10,Active
A002002,C002,Money Market,****3456,25000.00,USD,2020-11-05,Active
A003001,C003,Checking,****7890,1500.00,USD,2022-05-22,Active
A004001,C004,Savings,****2345,8750.25,USD,2020-08-10,Active
A005001,C005,Checking,****6789,0.00,USD,2023-02-14,Closed
```

### Validation Rules
- account_id: Unique, not null
- customer_id: Must exist in customers.csv (FK)
- account_type: IN ('Checking', 'Savings', 'Money Market')
- balance: >= 0
- opened_date: <= TODAY

---

## 3️⃣ TRANSACTIONS.CSV

**Purpose**: Individual transactions on accounts (HIGH VOLUME)

**File Location**: `/data/raw/transactions/transactions_20260717.csv`

### Column Definitions

| Column Name | Data Type | Nullable | Description | Example |
|-------------|-----------|----------|-------------|---------|
| transaction_id | STRING | NO | Unique transaction identifier | TXN001001 |
| account_id | STRING | NO | FK → accounts.account_id | A001001 |
| customer_id | STRING | NO | FK → customers.customer_id | C001 |
| transaction_type | STRING | NO | Type of transaction | Debit |
| amount | DECIMAL(15,2) | NO | Transaction amount | 250.50 |
| transaction_date | TIMESTAMP | NO | Date/time of transaction | 2026-07-15 14:30:00 |
| merchant_name | STRING | YES | Merchant/payee name | Starbucks |
| merchant_category | STRING | YES | Merchant category code | Food & Beverage |
| merchant_location | STRING | YES | Merchant location | New York, NY |
| description | STRING | YES | Transaction description | Coffee Shop Purchase |

### Sample Data
```csv
transaction_id,account_id,customer_id,transaction_type,amount,transaction_date,merchant_name,merchant_category,merchant_location,description
TXN001001,A001001,C001,Debit,250.50,2026-07-15 14:30:00,Starbucks,Food & Beverage,New York NY,Coffee Shop Purchase
TXN001002,A001001,C001,Debit,125.00,2026-07-14 10:15:00,Whole Foods,Grocery,New York NY,Grocery Shopping
TXN001003,A001001,C001,Credit,3500.00,2026-07-10 09:00:00,Employer,Direct Deposit,New York NY,Monthly Salary
TXN002001,A002001,C002,Debit,500.00,2026-07-15 16:45:00,Amazon,Online Retail,Los Angeles CA,Online Shopping
TXN002002,A002001,C002,Credit,2000.00,2026-07-12 08:00:00,Investment Account,Transfer,Los Angeles CA,Dividend Income
TXN003001,A003001,C003,Debit,75.00,2026-07-13 11:20:00,Shell Gas Station,Gas & Fuel,Chicago IL,Fuel Purchase
TXN003002,A003001,C003,Debit,150.00,2026-07-11 19:00:00,Restaurant ABC,Food & Beverage,Chicago IL,Dinner
TXN004001,A004001,C004,Debit,200.00,2026-07-15 13:00:00,Walgreens,Pharmacy,Houston TX,Pharmacy Purchase
```

### Validation Rules
- transaction_id: Unique, not null
- account_id: Must exist in accounts.csv (FK)
- customer_id: Must exist in customers.csv (FK)
- transaction_type: IN ('Debit', 'Credit')
- amount: > 0
- transaction_date: Not in future

---

## 4️⃣ POLICIES.CSV

**Purpose**: Insurance policy data owned by customers

**File Location**: `/data/raw/policies/policies_20260717.csv`

### Column Definitions

| Column Name | Data Type | Nullable | Description | Example |
|-------------|-----------|----------|-------------|---------|
| policy_id | STRING | NO | Unique policy identifier | P001001 |
| customer_id | STRING | NO | FK → customers.customer_id | C001 |
| policy_type | STRING | NO | Type of insurance | Health |
| policy_number | STRING | NO | Policy reference number | POL-2020-0001 |
| premium_amount | DECIMAL(15,2) | NO | Premium amount (monthly/annual) | 150.00 |
| start_date | DATE | NO | Policy start date (YYYY-MM-DD) | 2020-03-15 |
| end_date | DATE | YES | Policy end date (null if active) | 2025-03-14 |
| status | STRING | NO | Policy status | Active |

### Sample Data
```csv
policy_id,customer_id,policy_type,policy_number,premium_amount,start_date,end_date,status
P001001,C001,Health,POL-2020-0001,150.00,2020-03-15,,Active
P001002,C001,Auto,POL-2020-0002,120.00,2020-06-01,,Active
P001003,C001,Home,POL-2021-0001,200.00,2021-01-10,,Active
P002001,C002,Health,POL-2021-0003,175.00,2021-02-20,,Active
P002002,C002,Life,POL-2019-0001,75.00,2019-05-15,2024-05-14,Lapsed
P003001,C003,Auto,POL-2022-0001,100.00,2022-07-10,,Active
P003002,C003,Health,POL-2022-0002,160.00,2022-09-01,,Inactive
P004001,C004,Home,POL-2020-0003,180.00,2020-11-20,,Active
P004002,C004,Life,POL-2020-0004,85.00,2020-12-01,,Active
```

### Validation Rules
- policy_id: Unique, not null
- customer_id: Must exist in customers.csv (FK)
- policy_type: IN ('Life', 'Health', 'Auto', 'Home')
- premium_amount: > 0
- start_date: Not in future
- end_date: >= start_date OR NULL
- status: IN ('Active', 'Inactive', 'Lapsed')

---

## 5️⃣ CLAIMS.CSV

**Purpose**: Insurance claims against policies

**File Location**: `/data/raw/claims/claims_20260717.csv`

### Column Definitions

| Column Name | Data Type | Nullable | Description | Example |
|-------------|-----------|----------|-------------|---------|
| claim_id | STRING | NO | Unique claim identifier | CL001001 |
| policy_id | STRING | NO | FK → policies.policy_id | P001001 |
| customer_id | STRING | NO | FK → customers.customer_id | C001 |
| claim_amount | DECIMAL(15,2) | NO | Claimed amount | 2500.00 |
| claim_date | DATE | NO | Date claim occurred (YYYY-MM-DD) | 2026-07-10 |
| submission_date | DATE | NO | Date claim was submitted (YYYY-MM-DD) | 2026-07-11 |
| claim_status | STRING | NO | Status of claim | Open |
| claim_type | STRING | NO | Type of claim | Health |
| provider_id | STRING | YES | FK → providers.provider_id (if applicable) | PRV001 |

### Sample Data
```csv
claim_id,policy_id,customer_id,claim_amount,claim_date,submission_date,claim_status,claim_type,provider_id
CL001001,P001001,C001,2500.00,2026-07-10,2026-07-11,Open,Health,PRV001
CL001002,P001002,C001,5000.00,2026-06-15,2026-06-16,Approved,Auto,PRV002
CL001003,P001003,C001,1500.00,2026-05-20,2026-05-21,Closed,Home,
CL002001,P002001,C002,3000.00,2026-07-05,2026-07-06,Pending,Health,PRV001
CL002002,P002002,C002,1000.00,2026-04-10,2026-04-11,Rejected,Life,
CL003001,P003001,C003,8000.00,2026-07-01,2026-07-02,Open,Auto,PRV002
CL003002,P003002,C003,2000.00,2026-06-25,2026-06-26,Approved,Health,PRV001
CL004001,P004001,C004,4500.00,2026-07-12,2026-07-13,Open,Home,
CL004002,P004002,C004,50000.00,2026-03-15,2026-03-16,Approved,Life,
```

### Validation Rules
- claim_id: Unique, not null
- policy_id: Must exist in policies.csv (FK)
- customer_id: Must exist in customers.csv (FK)
- claim_amount: > 0
- claim_date: Not in future
- submission_date: >= claim_date
- claim_status: IN ('Open', 'Closed', 'Pending', 'Approved', 'Rejected')
- provider_id: If provided, must exist in providers.csv (FK)

---

## 6️⃣ PROVIDERS.CSV

**Purpose**: Healthcare/service provider reference data

**File Location**: `/data/raw/providers/providers_20260717.csv`

### Column Definitions

| Column Name | Data Type | Nullable | Description | Example |
|-------------|-----------|----------|-------------|---------|
| provider_id | STRING | NO | Unique provider identifier | PRV001 |
| provider_name | STRING | NO | Provider name | City Hospital |
| provider_type | STRING | NO | Type of provider | Hospital |
| location | STRING | YES | Full location address | 500 Medical Way |
| city | STRING | YES | City name | New York |
| country | STRING | YES | Country code | US |
| risk_rating | STRING | NO | Provider risk rating | Low |

### Sample Data
```csv
provider_id,provider_name,provider_type,location,city,country,risk_rating
PRV001,City Hospital,Hospital,500 Medical Way,New York,US,Low
PRV002,Auto Repair Plus,Auto Repair,1200 Highway St,Los Angeles,CA,US,Medium
PRV003,Community Health Clinic,Clinic,300 Oak St,Chicago,IL,US,Low
PRV004,Downtown Pharmacy,Pharmacy,100 Main St,Houston,TX,US,Low
PRV005,Regional Medical Center,Hospital,2000 Hospital Blvd,Phoenix,AZ,US,Medium
PRV006,Express Urgent Care,Clinic,400 Fast St,New York,NY,US,High
PRV007,State Lab Services,Lab,600 Test Ave,Los Angeles,CA,US,Low
```

### Validation Rules
- provider_id: Unique, not null
- provider_name: Not null
- provider_type: IN ('Hospital', 'Clinic', 'Lab', 'Pharmacy', 'Auto Repair')
- risk_rating: IN ('Low', 'Medium', 'High', 'Critical')

---

## 7️⃣ EVENTS.CSV

**Purpose**: Audit trail and system events (IMMUTABLE LOG)

**File Location**: `/data/raw/events/events_20260717.csv`

### Column Definitions

| Column Name | Data Type | Nullable | Description | Example |
|-------------|-----------|----------|-------------|---------|
| event_id | STRING | NO | Unique event identifier | EVT001001 |
| event_type | STRING | NO | Type of event | Create |
| entity_type | STRING | NO | Type of entity affected | Customer |
| entity_id | STRING | NO | ID of affected entity | C001 |
| event_timestamp | TIMESTAMP | NO | When event occurred | 2026-07-15 14:30:00 |
| user_id | STRING | YES | User who triggered event | USER123 |
| action | STRING | YES | Detailed action description | Customer created via API |

### Sample Data
```csv
event_id,event_type,entity_type,entity_id,event_timestamp,user_id,action
EVT001001,Create,Customer,C001,2026-07-01 10:00:00,USER123,Customer created via portal
EVT001002,Update,Customer,C001,2026-07-05 14:30:00,USER456,KYC status changed to Verified
EVT001003,Create,Account,A001001,2026-07-01 10:05:00,USER123,Checking account opened
EVT001004,Update,Account,A001001,2026-07-10 09:00:00,SYSTEM,Balance updated
EVT001005,Create,Policy,P001001,2026-07-01 10:10:00,USER123,Health policy created
EVT001006,Create,Claim,CL001001,2026-07-11 08:00:00,USER789,Claim submitted
EVT001007,Update,Claim,CL001001,2026-07-14 16:00:00,USER456,Claim status changed to Open
EVT001008,Read,Customer,C001,2026-07-15 10:00:00,USER123,Customer profile viewed
```

### Validation Rules
- event_id: Unique, not null
- event_type: IN ('Create', 'Update', 'Delete', 'Read')
- entity_type: IN ('Customer', 'Account', 'Transaction', 'Policy', 'Claim')
- event_timestamp: Not null

---

## 🔗 RELATIONSHIPS DIAGRAM

```
CUSTOMERS (Master Entity)
    │
    ├─── (1:N) ──→ ACCOUNTS
    │                   │
    │                   └─── (1:N) ──→ TRANSACTIONS
    │
    ├─── (1:N) ──→ POLICIES
    │                   │
    │                   └─── (1:N) ──→ CLAIMS
    │                                       │
    │                                       └─── (N:1) ──→ PROVIDERS
    │
    └─── (1:N) ──→ EVENTS (Audit Log)
```

---

## 📊 RELATIONSHIP MAPPING TABLE

| From Table | From Column | To Table | To Column | Cardinality | Relationship Type |
|------------|------------|----------|-----------|-------------|------------------|
| customers | customer_id | accounts | customer_id | 1:N | Customer owns multiple Accounts |
| customers | customer_id | policies | customer_id | 1:N | Customer owns multiple Policies |
| customers | customer_id | claims | customer_id | 1:N | Customer has multiple Claims (via policy) |
| customers | customer_id | events | entity_id | 1:N | Customer generates Events |
| accounts | account_id | transactions | account_id | 1:N | Account has multiple Transactions |
| transactions | customer_id | customers | customer_id | N:1 | Denormalized reference |
| policies | policy_id | claims | policy_id | 1:N | Policy has multiple Claims |
| claims | provider_id | providers | provider_id | N:1 | Claim processed by Provider |
| providers | provider_id | claims | provider_id | 1:N | Provider processes multiple Claims |

---

## 🔍 Foreign Key Relationships

### **accounts.csv**
```
accounts.customer_id ──MUST EXIST IN──> customers.customer_id
```
- Every account MUST have a valid customer
- Orphaned accounts (customer_id not in customers) should be flagged

### **transactions.csv**
```
transactions.account_id ──MUST EXIST IN──> accounts.account_id
transactions.customer_id ──MUST EXIST IN──> customers.customer_id
```
- Every transaction MUST belong to an existing account
- customer_id is denormalized (for query performance)

### **policies.csv**
```
policies.customer_id ──MUST EXIST IN──> customers.customer_id
```
- Every policy MUST belong to an existing customer

### **claims.csv**
```
claims.policy_id ──MUST EXIST IN──> policies.policy_id
claims.customer_id ──MUST EXIST IN──> customers.customer_id
claims.provider_id ──MUST EXIST IN──> providers.provider_id (if not null)
```
- Every claim MUST reference an existing policy
- Every claim MUST reference an existing customer
- provider_id is optional (not all claims have a provider)

---

## 📈 Data Volume & Partitioning Strategy

| Table | Expected Daily Volume | Partition Recommendation | Reason |
|-------|----------------------|------------------------|--------|
| customers | ~100 records | By load_date (bronze) | Small, slow-changing |
| accounts | ~500 records | By load_date (bronze) | Moderate, reference |
| transactions | ~10,000-100,000 records | By transaction_date (monthly) | **HIGH VOLUME** - partition essential |
| policies | ~200 records | By start_date (yearly) | Historical analysis |
| claims | ~500 records | By claim_date (monthly) | Medium volume, frequent queries |
| providers | ~50 records | By load_date (bronze) | Very small reference data |
| events | ~5,000-10,000 records | By event_date (daily) | **LOG DATA** - partition by day |

---

## 🎯 Sample Data Loading Strategy

### Option 1: CSV Files in `/data/raw/` folder
```
Path: /data/raw/customers/customers_20260717.csv
Path: /data/raw/accounts/accounts_20260717.csv
Path: /data/raw/transactions/transactions_20260717.csv
(etc.)
```

### Option 2: ADLS Storage
```
Path: /mnt/adls/raw/customers/customers_20260717.csv
Path: /mnt/adls/raw/accounts/accounts_20260717.csv
(etc.)
```

### Option 3: Database Extract
```sql
-- Extract from source database to CSV
SELECT * FROM source_db.customers 
WHERE load_date = CAST(CURRENT_DATE AS DATE)
INTO OUTFILE '/tmp/customers_20260717.csv'
FORMAT CSV WITH HEADER;
```

---

## ✅ Data Quality Checklist for Raw CSV Files

Before processing:

- [ ] **Customers**: No duplicate customer_ids, all dates valid, age >= 18
- [ ] **Accounts**: account_ids unique, customer_ids valid, balance >= 0
- [ ] **Transactions**: No duplicate txn_ids, amounts > 0, dates not future, FK references valid
- [ ] **Policies**: policy_ids unique, customer_ids valid, premium > 0, date logic correct
- [ ] **Claims**: claim_ids unique, policy/customer/provider FKs valid, amount > 0
- [ ] **Providers**: provider_ids unique, risk_rating in valid set
- [ ] **Events**: event_ids unique, timestamps valid, entity references exist

---

## 📝 Sample SQL to Test Relationships

```sql
-- Check for orphaned accounts (no customer)
SELECT * FROM raw_accounts a
LEFT JOIN raw_customers c ON a.customer_id = c.customer_id
WHERE c.customer_id IS NULL;  -- Should return 0 rows

-- Check for orphaned transactions
SELECT * FROM raw_transactions t
LEFT JOIN raw_accounts a ON t.account_id = a.account_id
WHERE a.account_id IS NULL;  -- Should return 0 rows

-- Check for orphaned claims
SELECT * FROM raw_claims cl
LEFT JOIN raw_policies p ON cl.policy_id = p.policy_id
WHERE p.policy_id IS NULL;  -- Should return 0 rows

-- Verify claim dates are logical
SELECT * FROM raw_claims
WHERE submission_date < claim_date;  -- Should return 0 rows

-- Check for future transactions
SELECT * FROM raw_transactions
WHERE CAST(transaction_date AS DATE) > CURRENT_DATE;  -- Should return 0 rows
```

---

## 🔑 Key Points to Remember

1. **PK = Primary Key** (must be unique, not null)
2. **FK = Foreign Key** (must reference existing record in parent table)
3. **customer_id** is the central hub - all other tables trace back to it
4. **Transactions & Events** are high-volume - need partitioning
5. **Providers** is a reference table - won't change frequently
6. **Nulls allowed** only on columns marked "YES" in Nullable column
7. **Dates** must be in YYYY-MM-DD format (no timestamps in basic fields)
8. **Amounts** are DECIMAL(15,2) = up to 13 digits + 2 decimals

---

**Version**: 1.0
**Created**: 2026-07-17