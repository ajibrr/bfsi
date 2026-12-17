# MAGIC %md
# MAGIC # Generate Combined Data: Normal + Quarantine Mixed
# MAGIC 25,000 good customers + 500 bad customers in SAME dataset
# MAGIC Later apply rules to identify and quarantine the bad ones

# COMMAND ----------

from faker import Faker
import random
from datetime import datetime, timedelta
import os
import pandas as pd

fake = Faker()

print("\n" + "="*80)
print("🎯 COMBINED DATA GENERATOR - Normal + Bad Records Mixed")
print("="*80)
print("Generating 25,000 normal + 500 bad = 25,500 total customers")
print(f"Start time: {datetime.now()}")
print("="*80 + "\n")

# Configuration
NORMAL_CONFIG = {
    'customers': 1,                    # Good customers
    'accounts_per_customer': (2, 4),
    'transactions_per_account': (10, 25),
    'policies_per_customer': (1, 3),
    'claims_per_policy': (0, 2),
    'providers': 200,
    'events_per_customer': (20, 60),
}

QUARANTINE_CONFIG = {
    'quarantine_customers': 500,            # Bad customers (MIXED IN!)
    'accounts_per_customer': (2, 4),
    'transactions_per_account': (10, 25),
    'policies_per_customer': (1, 3),
    'claims_per_policy': (0, 2),
    'events_per_customer': (20, 60),
}

# ============================================
# HELPER FUNCTIONS
# ============================================

def generate_high_risk_country():
    high_risk = ['RU', 'CN', 'IR', 'KP', 'SY', 'VE', 'CU']
    return random.choice(high_risk)

def generate_quarantine_reason():
    reasons = [
        'Multiple failed KYC attempts',
        'PEP (Politically Exposed Person)',
        'OFAC Sanctions Match',
        'Suspected Money Laundering',
        'Structuring Pattern Detected',
        'False Documentation',
        'High-Risk Country',
        'Unusual Activity Pattern',
    ]
    return random.choice(reasons)

# ============================================
# PART 1: NORMAL CUSTOMERS (25,000)
# ============================================

print("🟢 STEP 1/8: Generating NORMAL Customers (25,000)...")

normal_customers = []
for i in range(NORMAL_CONFIG['customers']):
    normal_customers.append({
        'customer_id': f'C{i+1:06d}',        # Good ID: C000001-C025000
        'first_name': fake.first_name(),
        'last_name': fake.last_name(),
        'email': fake.email(),
        'phone': fake.phone_number(),
        'date_of_birth': fake.date_of_birth(minimum_age=18, maximum_age=80).isoformat(),
        'address': fake.street_address(),
        'city': fake.city(),
        'state': fake.state_abbr(),
        'country': random.choice(['US', 'CA', 'UK', 'AU']),  # Low-risk countries
        'kyc_status': random.choice(['Verified', 'Verified', 'Verified', 'Pending']),  # Mostly verified
        'risk_score': random.randint(0, 40),  # Low risk
        'is_quarantined': False,
        'quarantine_flag': None,
    })

print(f"   ✅ Generated {len(normal_customers):,} normal customers")

# ============================================
# PART 2: BAD CUSTOMERS (500) - MIXED INTO SAME LIST
# ============================================

print("🔴 STEP 2/8: Generating BAD Customers (500) - WILL MIX WITH NORMAL...")

bad_customers = []
for i in range(QUARANTINE_CONFIG['quarantine_customers']):
    # Use customer IDs that BLEND in with normal IDs
    cust_num = NORMAL_CONFIG['customers'] + i + 1
    
    bad_customers.append({
        'customer_id': f'C{cust_num:06d}',   # C025001-C025500 (looks normal!)
        'first_name': fake.first_name(),
        'last_name': fake.last_name(),
        'email': fake.email(),
        'phone': fake.phone_number(),
        'date_of_birth': fake.date_of_birth(minimum_age=18, maximum_age=85).isoformat(),
        'address': fake.street_address(),
        'city': fake.city(),
        'state': fake.state_abbr(),
        'country': generate_high_risk_country(),  # ❌ High-risk country!
        'kyc_status': random.choice(['Rejected', 'Rejected', 'Rejected', 'Pending', 'Pending']),  # ❌ Often rejected
        'risk_score': random.randint(70, 100),  # ❌ High risk!
        'is_quarantined': False,  # Will be flagged later by rules
        'quarantine_flag': generate_quarantine_reason(),  # Why it's bad
    })

print(f"   ✅ Generated {len(bad_customers):,} bad customers (mixed indicators)")

# ============================================
# COMBINE NORMAL + BAD
# ============================================

print("\n🔀 STEP 3/8: MIXING normal + bad customers into SINGLE dataset...")

# Combine into one list
all_customers = normal_customers + bad_customers

# Shuffle so bad customers are scattered throughout
random.shuffle(all_customers)

print(f"   ✅ Total customers in dataset: {len(all_customers):,} (mixed)")

# ============================================
# NORMAL ACCOUNTS
# ============================================

print("🟢 STEP 4/8: Generating Accounts (from all customers)...")

accounts = []
account_id = 0

for customer in all_customers:
    num_accounts = random.randint(NORMAL_CONFIG['accounts_per_customer'][0],
                                  NORMAL_CONFIG['accounts_per_customer'][1])
    for _ in range(num_accounts):
        account_id += 1
        
        # If customer is flagged as bad, accounts might have issues
        is_bad_customer = customer['kyc_status'] == 'Rejected' or customer['risk_score'] > 60
        
        accounts.append({
            'account_id': f'A{account_id:07d}',
            'customer_id': customer['customer_id'],
            'account_type': random.choice(['Checking', 'Savings', 'Money Market']),
            'account_number': f"****{random.randint(1000, 9999)}",
            'balance': round(random.uniform(100, 100000), 2),
            'currency': 'USD',
            'opened_date': (datetime.now() - timedelta(days=random.randint(30, 3650))).date().isoformat(),
            'status': random.choice(['Active', 'Closed']) if not is_bad_customer else random.choice(['Frozen', 'Suspended', 'Active']),
            'risk_score': customer['risk_score'] + random.randint(-10, 20),  # Correlate with customer
        })

print(f"   ✅ Generated {len(accounts):,} accounts")

# ============================================
# TRANSACTIONS
# ============================================

print("🟢 STEP 5/8: Generating Transactions (10-25 per account)...")

transactions = []
txn_id = 0
base_date = datetime.now() - timedelta(days=30)

for account in accounts:
    customer = next(c for c in all_customers if c['customer_id'] == account['customer_id'])
    is_bad_customer = customer['kyc_status'] == 'Rejected' or customer['risk_score'] > 60
    
    num_txns = random.randint(10, 25)
    for _ in range(num_txns):
        txn_id += 1
        txn_date = base_date + timedelta(days=random.randint(0, 30))
        
        transactions.append({
            'transaction_id': f'TXN{txn_id:09d}',
            'account_id': account['account_id'],
            'customer_id': account['customer_id'],
            'transaction_type': random.choice(['Debit', 'Credit']),
            'amount': round(random.uniform(10, 5000), 2) if not is_bad_customer else round(random.uniform(5000, 50000), 2),  # Bad: larger amounts
            'transaction_date': txn_date.date().isoformat(),
            'merchant_name': fake.company() if not is_bad_customer else random.choice(['Wire Service', 'Offshore Bank', 'Exchange']),
            'merchant_category': random.choice(['Food & Beverage', 'Retail', 'Gas', 'Utilities']) if not is_bad_customer else random.choice(['High Risk', 'Unregulated']),
            'merchant_location': f"{fake.city()}, {fake.state_abbr()}" if not is_bad_customer else generate_high_risk_country(),
            'description': fake.sentence(),
        })

print(f"   ✅ Generated {len(transactions):,} transactions")

# ============================================
# POLICIES
# ============================================

print("🟢 STEP 6/8: Generating Policies...")

policies = []
policy_id = 0

for customer in all_customers:
    is_bad_customer = customer['kyc_status'] == 'Rejected' or customer['risk_score'] > 60
    
    num_policies = random.randint(NORMAL_CONFIG['policies_per_customer'][0],
                                  NORMAL_CONFIG['policies_per_customer'][1])
    for _ in range(num_policies):
        policy_id += 1
        start_date = datetime.now() - timedelta(days=random.randint(30, 3650))
        
        policies.append({
            'policy_id': f'P{policy_id:07d}',
            'customer_id': customer['customer_id'],
            'policy_type': random.choice(['Health', 'Auto', 'Home', 'Life']),
            'policy_number': f"POL-{random.randint(2020, 2026)}-{random.randint(1, 9999):04d}",
            'premium_amount': round(random.uniform(50, 500), 2),
            'start_date': start_date.date().isoformat(),
            'end_date': (start_date + timedelta(days=365)).date().isoformat() if random.random() > 0.5 else None,
            'status': random.choice(['Active', 'Closed']) if not is_bad_customer else random.choice(['Suspended', 'Active']),
            'risk_score': customer['risk_score'] + random.randint(-5, 15),
        })

print(f"   ✅ Generated {len(policies):,} policies")

# ============================================
# CLAIMS
# ============================================

print("🟢 STEP 7/8: Generating Claims...")

claims = []
claim_id = 0

for policy in policies:
    customer = next(c for c in all_customers if c['customer_id'] == policy['customer_id'])
    is_bad_customer = customer['kyc_status'] == 'Rejected' or customer['risk_score'] > 60
    
    num_claims = random.randint(0, 2) if not is_bad_customer else random.randint(0, 5)  # Bad: more claims
    
    for _ in range(num_claims):
        claim_id += 1
        claim_date = datetime.now() - timedelta(days=random.randint(1, 90))
        
        claims.append({
            'claim_id': f'CL{claim_id:07d}',
            'policy_id': policy['policy_id'],
            'customer_id': policy['customer_id'],
            'claim_amount': round(random.uniform(100, 50000), 2),
            'claim_date': claim_date.date().isoformat(),
            'submission_date': (claim_date + timedelta(days=random.randint(1, 5))).date().isoformat(),
            'claim_status': random.choice(['Closed', 'Approved']) if not is_bad_customer else random.choice(['Denied', 'Rejected', 'Closed']),
            'claim_type': policy['policy_type'],
            'fraud_flag': is_bad_customer and random.random() > 0.5,  # Bad: more fraud flags
        })

print(f"   ✅ Generated {len(claims):,} claims")

# ============================================
# EVENTS
# ============================================

print("🟢 STEP 8/8: Generating Events...")

events = []
event_id = 0
base_event_date = datetime.now() - timedelta(days=90)

for customer in all_customers:
    is_bad_customer = customer['kyc_status'] == 'Rejected' or customer['risk_score'] > 60
    
    num_events = random.randint(20, 60)
    for _ in range(num_events):
        event_id += 1
        event_date = base_event_date + timedelta(days=random.randint(0, 90))
        
        events.append({
            'event_id': f'EVT{event_id:08d}',
            'event_type': random.choice(['Create', 'Update', 'Delete', 'Read', 'Flag']),
            'entity_type': random.choice(['Customer', 'Account', 'Transaction', 'Policy', 'Claim']),
            'entity_id': customer['customer_id'],
            'event_timestamp': event_date.isoformat(),
            'user_id': f"USER{random.randint(1, 1000)}",
            'action': random.choice(['Login', 'Create Record', 'Update Record', 'Review', 'Escalate']) if not is_bad_customer else random.choice(['Flag', 'Escalate', 'Investigate', 'Review']),
        })

print(f"   ✅ Generated {len(events):,} events")

# ============================================
# SUMMARY
# ============================================

print("\n" + "="*80)
print("📊 COMBINED DATA GENERATION SUMMARY")
print("="*80)

total_records = (
    len(all_customers) +
    len(accounts) +
    len(transactions) +
    len(policies) +
    len(claims) +
    len(events)
)

print(f"\nCustomers Breakdown:")
print(f"  Normal customers:      {NORMAL_CONFIG['customers']:>6,}")
print(f"  Bad customers:         {QUARANTINE_CONFIG['quarantine_customers']:>6,} (MIXED IN!)")
print(f"  ─────────────────────────────")
print(f"  TOTAL customers:       {len(all_customers):>6,} (shuffled together)")

print(f"\nOther Records:")
print(f"  Accounts:              {len(accounts):>6,}")
print(f"  Transactions:          {len(transactions):>6,}")
print(f"  Policies:              {len(policies):>6,}")
print(f"  Claims:                {len(claims):>6,}")
print(f"  Events:                {len(events):>6,}")
print("  " + "─"*60)
print(f"  TOTAL RECORDS:         {total_records:>6,}")

print("\n🎯 KEY POINTS:")
print("  ✅ Bad customers are MIXED with normal customers")
print("  ✅ They have REALISTIC bad indicators:")
print("     - High-risk countries (RU, CN, IR, KP, SY, VE, CU)")
print("     - Rejected/Pending KYC status")
print("     - High risk scores (70-100)")
print("     - Larger transactions")
print("     - More claims")
print("     - Suspicious patterns")
print("  ✅ Customer IDs are sequential and look normal")
print("  ✅ Later, RULES will identify and quarantine them")

print("="*80 + "\n")

# ============================================
# SAVE TO CSV
# ============================================

print("💾 SAVING TO CSV FILES...")
print("💾 SAVING TO CSV FILES...")
print("💾 SAVING TO CSV FILES...")
print("💾 SAVING TO CSV FILES...")

print("─"*80)

output_dir = "/dbfs/data/raw"
print(f"Output Directory = {os.path.abspath(output_dir)}")
os.makedirs(output_dir, exist_ok=True)
print(f"Output Directory = {os.path.abspath(output_dir)}")
print(f"Output Directory = {os.path.abspath(output_dir)}")
print(f"Output Directory = {os.path.abspath(output_dir)}")
print(f"Output Directory = {os.path.abspath(output_dir)}")

timestamp = datetime.now().strftime("%Y%m%d")

# Save customers with ALL indicators
df_customers = pd.DataFrame(all_customers)
file_customers = f"{output_dir}/customers_{timestamp}.csv"
df_customers.to_csv(file_customers, index=False)
print(f"✅ Saved: customers_{timestamp}.csv")
print(f"   Total: {len(df_customers):,} customers (25K good + 500 bad MIXED)")

df_accounts = pd.DataFrame(accounts)
file_accounts = f"{output_dir}/accounts_{timestamp}.csv"
df_accounts.to_csv(file_accounts, index=False)
print(f"✅ Saved: accounts_{timestamp}.csv ({len(df_accounts):,} rows)")

df_transactions = pd.DataFrame(transactions)
file_transactions = f"{output_dir}/transactions_{timestamp}.csv"
df_transactions.to_csv(file_transactions, index=False)
print(f"✅ Saved: transactions_{timestamp}.csv ({len(df_transactions):,} rows)")

df_policies = pd.DataFrame(policies)
file_policies = f"{output_dir}/policies_{timestamp}.csv"
df_policies.to_csv(file_policies, index=False)
print(f"✅ Saved: policies_{timestamp}.csv ({len(df_policies):,} rows)")

df_claims = pd.DataFrame(claims)
file_claims = f"{output_dir}/claims_{timestamp}.csv"
df_claims.to_csv(file_claims, index=False)
print(f"✅ Saved: claims_{timestamp}.csv ({len(df_claims):,} rows)")

df_events = pd.DataFrame(events)
file_events = f"{output_dir}/events_{timestamp}.csv"
df_events.to_csv(file_events, index=False)
print(f"✅ Saved: events_{timestamp}.csv ({len(df_events):,} rows)")

print("─"*80)
print(f"✅ ALL FILES SAVED TO: {output_dir}/")

print("\n" + "="*80)
print("🎉 DATA GENERATION COMPLETE!")
print("="*80)

print("\nNext Steps:")
print("  1. Run normal Bronze/Silver/Gold ingestion (will include bad records)")
print("  2. Run NEW Gold quarantine detection notebook")
print("  3. Rules will identify bad records and create quarantine table")
print("  4. You now have a quarantine_flagged table with records that FAILED rules")

print("\n✅ Script execution completed successfully!")
print("="*80 + "\n")


