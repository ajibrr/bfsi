"""
BFSI Databricks Project - Enhanced Dummy Data Generator
- Proper Primary Key & Foreign Key relationships
- Referential integrity validation
- Data quality checks
- Comprehensive error handling & logging
"""

import os
import csv
from datetime import datetime, timedelta
import random
from faker import Faker
import json
import sys
import time

# Initialize Faker
fake = Faker()

# # Configuration
# DATA_CONFIG = {
#     'customers': 100,
#     'accounts_per_customer': (1, 5),        
#     'transactions_per_account': (5, 20),
#     'policies_per_customer': (1, 3),
#     'claims_per_policy': (0, 3),
#     'providers': 50,
#     'events_per_customer': (20, 50),
# }

DATA_CONFIG = {
    'customers': 10_000,                    # ✅ Good production-like scale
    'accounts_per_customer': (2, 4),        # ✅ Realistic
    'transactions_per_account': (10, 25),   # ✅ MODERATE (not too high!)
    'policies_per_customer': (1, 3),        # ✅ Realistic
    'claims_per_policy': (0, 3),            # ✅ Realistic
    'providers': 200,                       # ✅ Good provider diversity
    'events_per_customer': (10, 25),        # ✅ Good event volume
}
#Stress Testing 
# DATA_CONFIG = {
#     'customers': 3_000,                    
#     'accounts_per_customer': (2, 4),       
#     'transactions_per_account': (10, 20),   
#     'policies_per_customer': (1, 3),        #
#     'claims_per_policy': (0, 2),            
#     'providers': 100,                       
#     'events_per_customer': (10, 25),        
# }
#free account 
# DATA_CONFIG = {
#     'customers': 500,              # ⭐ GOOD
#     'accounts_per_customer': (1, 2),
#     'transactions_per_account': (5, 15),  # ⭐ GOOD
#     'policies_per_customer': (1, 2),
#     'claims_per_policy': (0, 1),
#     'providers': 50,
#     'events_per_customer': (10, 30),
# }
OUTPUT_DIR = "data/raw"
TIMESTAMP = datetime.now().strftime("%Y%m%d")

# Valid values
VALID_VALUES = {
    'kyc_status': ['Verified', 'Pending', 'Rejected'],
    'account_type': ['Checking', 'Savings', 'Money Market'],
    'account_status': ['Active', 'Closed', 'Suspended'],
    'transaction_type': ['Debit', 'Credit'],
    'merchant_category': ['Food & Beverage', 'Grocery', 'Gas & Fuel', 'Online Retail', 
                         'Pharmacy', 'Utilities', 'Entertainment', 'Travel', 'Healthcare'],
    'policy_type': ['Life', 'Health', 'Auto', 'Home'],
    'policy_status': ['Active', 'Inactive', 'Lapsed'],
    'claim_status': ['Open', 'Closed', 'Pending', 'Approved', 'Rejected'],
    'claim_type': ['Health', 'Auto', 'Home', 'Life'],
    'provider_type': ['Hospital', 'Clinic', 'Lab', 'Pharmacy', 'Auto Repair'],
    'risk_rating': ['Low', 'Medium', 'High', 'Critical'],
    'event_type': ['Create', 'Update', 'Delete', 'Read'],
    'entity_type': ['Customer', 'Account', 'Transaction', 'Policy', 'Claim'],
    'currency': ['USD', 'EUR', 'GBP', 'CAD'],
}


class DataQualityReport:
    """Track data quality metrics"""
    
    def __init__(self):
        self.checks = {}
    
    def add_check(self, check_name, passed, details=""):
        self.checks[check_name] = {
            'passed': passed,
            'details': details,
            'status': '[PASS]' if passed else '[FAIL]'
        }

    def print_report(self):
        print("\n" + "=" * 70)
        print("DATA QUALITY VALIDATION REPORT")
        print("=" * 70)
        for check_name, result in self.checks.items():
            status = result['status']
            details = f" ({result['details']})" if result['details'] else ""
            print(f"  {status}  {check_name:.<52}{details}")
        print("=" * 70)


class EnhancedDummyDataGenerator:
    """Generate realistic dummy data with full FK validation"""
    
    def __init__(self):
        self.customers = []
        self.accounts = []
        self.transactions = []
        self.policies = []
        self.claims = []
        self.providers = []
        self.events = []
        self.quality_report = DataQualityReport()
        self.errors = []
        self.warnings = []
        self.start_time = time.time()
        self.total_generated = 0
        self.total_written = 0

    def log_error(self, msg):
        """Log error"""
        self.errors.append(msg)
        print(f"[ERROR] {msg}")

    def log_warning(self, msg):
        """Log warning"""
        self.warnings.append(msg)
        print(f"[WARN]  {msg}")

    def log_info(self, msg):
        """Log info"""
        print(f"[INFO]  {msg}")

    # ========================================================================
    # PROGRESS REPORTING
    # ========================================================================

    @staticmethod
    def _fmt_duration(seconds):
        """Format seconds as a human-readable H/M/S string"""
        seconds = int(seconds)
        h, rem = divmod(seconds, 3600)
        m, s = divmod(rem, 60)
        if h:
            return f"{h}h {m:02d}m {s:02d}s"
        if m:
            return f"{m}m {s:02d}s"
        return f"{s}s"

    @staticmethod
    def _mem_status():
        """Return a short RAM-usage string: process RSS + system used/total.

        Uses psutil for live stats when available; otherwise falls back to the
        stdlib `resource` module (peak RSS only, no extra dependency)."""
        try:
            import psutil
            proc_rss = psutil.Process().memory_info().rss
            vm = psutil.virtual_memory()
            return (
                f"RAM proc {proc_rss / 1024**3:5.2f}GB | "
                f"sys {vm.used / 1024**3:.1f}/{vm.total / 1024**3:.1f}GB ({vm.percent:.0f}%)"
            )
        except Exception:
            try:
                import resource
                peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                # macOS reports ru_maxrss in bytes; Linux reports it in kilobytes.
                peak_gb = peak / 1024**3 if sys.platform == "darwin" else peak / 1024**2
                return f"RAM proc peak {peak_gb:5.2f}GB"
            except Exception:
                return "RAM info unavailable"

    def _progress(self, phase, done, est_total, phase_start):
        """Print an in-place progress line: processed / pending / rate / ETA / elapsed."""
        now = time.time()
        elapsed_total = now - self.start_time
        elapsed_phase = now - phase_start
        rate = done / elapsed_phase if elapsed_phase > 0 else 0
        pending = max(est_total - done, 0)
        pct = (done / est_total * 100) if est_total else 0
        eta = pending / rate if rate > 0 else 0
        print(
            f"\r  {phase:<12} {done:>11,} / ~{est_total:<11,} "
            f"({pct:5.1f}%) | pending ~{pending:>11,} | {rate:>8,.0f} rec/s "
            f"| ETA {self._fmt_duration(eta):>9} | elapsed {self._fmt_duration(elapsed_total)} "
            f"| {self._mem_status()}   ",
            end="", flush=True,
        )

    def _finish_phase(self, phase, count, phase_start):
        """Close the progress line and print a per-phase 'written' summary."""
        self.total_generated += count
        self.total_written += count
        elapsed_phase = time.time() - phase_start
        rate = count / elapsed_phase if elapsed_phase > 0 else 0
        print(
            f"  [DONE] {phase:<12} written {count:>11,} records "
            f"| phase {self._fmt_duration(elapsed_phase)} @ {rate:,.0f} rec/s "
            f"| total written {self.total_written:,} "
            f"| total elapsed {self._fmt_duration(time.time() - self.start_time)} "
            f"| {self._mem_status()}"
        )

    def create_output_dirs(self):
        """Create directory structure"""
        subdirs = ['customers', 'accounts', 'transactions', 'policies', 
                   'claims', 'providers', 'events']
        try:
            for subdir in subdirs:
                path = os.path.join(OUTPUT_DIR, subdir)
                os.makedirs(path, exist_ok=True)
            self.log_info(f"Created directory structure in '{OUTPUT_DIR}'")
        except Exception as e:
            self.log_error(f"Failed to create directories: {e}")
            sys.exit(1)
    
    # ========================================================================
    # GENERATION METHODS
    # ========================================================================
    
    def generate_customers(self):
        """Generate CUSTOMERS (Base table, no FKs)"""
        print("\nGenerating CUSTOMERS...")
        phase_start = time.time()
        est_total = DATA_CONFIG['customers']
        report_every = max(1, est_total // 200)

        for i in range(DATA_CONFIG['customers']):
            dob = fake.date_of_birth(minimum_age=18, maximum_age=80)
            customer = {
                'customer_id': f"C{str(i+1).zfill(4)}",           # PK
                'first_name': fake.first_name(),
                'last_name': fake.last_name(),
                'email': fake.email(),
                'phone': fake.phone_number()[:20],
                'date_of_birth': dob.strftime("%Y-%m-%d"),
                'address': fake.street_address(),
                'city': fake.city(),
                'state': fake.state_abbr(),
                'country': 'US',
                'kyc_status': random.choice(VALID_VALUES['kyc_status']),
            }
            self.customers.append(customer)
            if (i + 1) % report_every == 0:
                self._progress("CUSTOMERS", i + 1, est_total, phase_start)

        self._progress("CUSTOMERS", len(self.customers), est_total, phase_start)
        print()  # close the progress line before save output
        self.save_to_csv('customers', self.customers)
        self._finish_phase("CUSTOMERS", len(self.customers), phase_start)
        return len(self.customers)
    
    def generate_accounts(self):
        """Generate ACCOUNTS with FK to CUSTOMERS"""
        print("\nGenerating ACCOUNTS with FK -> CUSTOMERS...")
        phase_start = time.time()
        lo, hi = DATA_CONFIG['accounts_per_customer']
        est_total = int(len(self.customers) * (lo + hi) / 2)
        report_every = max(1, est_total // 200)

        account_id_counter = 1
        account_count = 0

        for customer in self.customers:
            num_accounts = random.randint(*DATA_CONFIG['accounts_per_customer'])

            for _ in range(num_accounts):
                account = {
                    'account_id': f"A{str(account_id_counter).zfill(6)}",    # PK
                    'customer_id': customer['customer_id'],                   # FK -> customers.customer_id
                    'account_type': random.choice(VALID_VALUES['account_type']),
                    'account_number': f"****{random.randint(1000, 9999)}",
                    'balance': round(random.uniform(0, 100000), 2),
                    'currency': random.choice(VALID_VALUES['currency']),
                    'opened_date': (datetime.now() - timedelta(days=random.randint(30, 2000))).strftime("%Y-%m-%d"),
                    'status': random.choice(VALID_VALUES['account_status']),
                }
                self.accounts.append(account)
                account_count += 1
                account_id_counter += 1
                if account_count % report_every == 0:
                    self._progress("ACCOUNTS", account_count, est_total, phase_start)

        self._progress("ACCOUNTS", account_count, est_total, phase_start)
        print()  # close the progress line before save output
        self.save_to_csv('accounts', self.accounts)
        self._finish_phase("ACCOUNTS", account_count, phase_start)
        return account_count
    
    def generate_transactions(self):
        """Generate TRANSACTIONS with FK to ACCOUNTS & CUSTOMERS"""
        print("\nGenerating TRANSACTIONS with FKs -> ACCOUNTS, CUSTOMERS...")
        phase_start = time.time()
        lo, hi = DATA_CONFIG['transactions_per_account']
        est_total = int(len(self.accounts) * (lo + hi) / 2)
        report_every = max(1, est_total // 200)

        txn_id_counter = 1
        txn_count = 0

        for account in self.accounts:
            num_transactions = random.randint(*DATA_CONFIG['transactions_per_account'])

            for _ in range(num_transactions):
                txn_date = datetime.now() - timedelta(days=random.randint(0, 90))
                transaction = {
                    'transaction_id': f"TXN{str(txn_id_counter).zfill(8)}",   # PK
                    'account_id': account['account_id'],                      # FK -> accounts.account_id
                    'customer_id': account['customer_id'],                    # FK -> customers.customer_id (denormalized)
                    'transaction_type': random.choice(VALID_VALUES['transaction_type']),
                    'amount': round(random.uniform(10, 5000), 2),
                    'transaction_date': txn_date.strftime("%Y-%m-%d %H:%M:%S"),
                    'merchant_name': fake.company() if random.random() > 0.3 else "ATM Withdrawal",
                    'merchant_category': random.choice(VALID_VALUES['merchant_category']),
                    'merchant_location': f"{fake.city()}, {fake.state_abbr()}",
                    'description': fake.sentence(nb_words=4),
                }
                self.transactions.append(transaction)
                txn_count += 1
                txn_id_counter += 1
                if txn_count % report_every == 0:
                    self._progress("TRANSACTIONS", txn_count, est_total, phase_start)

        self._progress("TRANSACTIONS", txn_count, est_total, phase_start)
        print()  # close the progress line before save output
        self.save_to_csv('transactions', self.transactions)
        self._finish_phase("TRANSACTIONS", txn_count, phase_start)
        return txn_count
    
    def generate_policies(self):
        """Generate POLICIES with FK to CUSTOMERS"""
        print("\nGenerating POLICIES with FK -> CUSTOMERS...")
        phase_start = time.time()
        lo, hi = DATA_CONFIG['policies_per_customer']
        est_total = int(len(self.customers) * (lo + hi) / 2)
        report_every = max(1, est_total // 200)

        policy_id_counter = 1
        policy_count = 0

        for customer in self.customers:
            num_policies = random.randint(*DATA_CONFIG['policies_per_customer'])
            
            for _ in range(num_policies):
                start_date = datetime.now() - timedelta(days=random.randint(30, 2000))
                end_date = None
                status = random.choice(VALID_VALUES['policy_status'])
                
                if status == 'Lapsed' or random.random() > 0.7:
                    end_date = (start_date + timedelta(days=random.randint(365, 1825))).strftime("%Y-%m-%d")
                
                policy = {
                    'policy_id': f"P{str(policy_id_counter).zfill(6)}",       # PK
                    'customer_id': customer['customer_id'],                   # FK -> customers.customer_id
                    'policy_type': random.choice(VALID_VALUES['policy_type']),
                    'policy_number': f"POL-{random.randint(2018, 2026)}-{random.randint(1000, 9999)}",
                    'premium_amount': round(random.uniform(50, 500), 2),
                    'start_date': start_date.strftime("%Y-%m-%d"),
                    'end_date': end_date if end_date else "",
                    'status': status,
                }
                self.policies.append(policy)
                policy_count += 1
                policy_id_counter += 1
                if policy_count % report_every == 0:
                    self._progress("POLICIES", policy_count, est_total, phase_start)

        self._progress("POLICIES", policy_count, est_total, phase_start)
        print()  # close the progress line before save output
        self.save_to_csv('policies', self.policies)
        self._finish_phase("POLICIES", policy_count, phase_start)
        return policy_count
    
    def generate_providers(self):
        """Generate PROVIDERS (Reference data, no FKs)"""
        print("\nGenerating PROVIDERS (reference data)...")
        phase_start = time.time()
        est_total = DATA_CONFIG['providers']
        report_every = max(1, est_total // 200)

        for i in range(DATA_CONFIG['providers']):
            provider = {
                'provider_id': f"PRV{str(i+1).zfill(4)}",                    # PK
                'provider_name': fake.company(),
                'provider_type': random.choice(VALID_VALUES['provider_type']),
                'location': fake.street_address(),
                'city': fake.city(),
                'country': 'US',
                'risk_rating': random.choice(VALID_VALUES['risk_rating']),
            }
            self.providers.append(provider)
            if (i + 1) % report_every == 0:
                self._progress("PROVIDERS", i + 1, est_total, phase_start)

        self._progress("PROVIDERS", len(self.providers), est_total, phase_start)
        print()  # close the progress line before save output
        self.save_to_csv('providers', self.providers)
        self._finish_phase("PROVIDERS", len(self.providers), phase_start)
        return len(self.providers)
    
    def generate_claims(self):
        """Generate CLAIMS with FK to POLICIES, CUSTOMERS, PROVIDERS"""
        print("\nGenerating CLAIMS with FKs -> POLICIES, CUSTOMERS, PROVIDERS...")
        phase_start = time.time()
        lo, hi = DATA_CONFIG['claims_per_policy']
        est_total = int(len(self.policies) * (lo + hi) / 2)
        report_every = max(1, est_total // 200)

        claim_id_counter = 1
        claim_count = 0
        claims_without_provider = 0

        for policy in self.policies:
            num_claims = random.randint(*DATA_CONFIG['claims_per_policy'])
            
            for _ in range(num_claims):
                claim_date = datetime.now() - timedelta(days=random.randint(1, 180))
                submission_date = claim_date + timedelta(days=random.randint(0, 7))
                
                # FK to provider (optional - 30% have no provider)
                provider_id = ""
                if random.random() > 0.3 and self.providers:
                    provider_id = random.choice(self.providers)['provider_id']
                    # Track provider assignments
                else:
                    claims_without_provider += 1
                
                claim = {
                    'claim_id': f"CL{str(claim_id_counter).zfill(6)}",       # PK
                    'policy_id': policy['policy_id'],                        # FK -> policies.policy_id
                    'customer_id': policy['customer_id'],                    # FK -> customers.customer_id (denormalized)
                    'claim_amount': round(random.uniform(100, 50000), 2),
                    'claim_date': claim_date.strftime("%Y-%m-%d"),
                    'submission_date': submission_date.strftime("%Y-%m-%d"),
                    'claim_status': random.choice(VALID_VALUES['claim_status']),
                    'claim_type': policy['policy_type'],                    # Derived from policy
                    'provider_id': provider_id,                              # FK -> providers.provider_id (optional)
                }
                self.claims.append(claim)
                claim_count += 1
                claim_id_counter += 1
                if claim_count % report_every == 0:
                    self._progress("CLAIMS", claim_count, est_total, phase_start)

        self._progress("CLAIMS", claim_count, est_total, phase_start)
        print()  # close the progress line before save output
        self.save_to_csv('claims', self.claims)
        self._finish_phase("CLAIMS", claim_count, phase_start)
        print(f"         - {claims_without_provider} claims without provider (nullable FK)")
        return claim_count
    
    def generate_events(self):
        """Generate EVENTS (Immutable log - references various entities)"""
        print("\nGenerating EVENTS (audit log)...")
        phase_start = time.time()
        lo, hi = DATA_CONFIG['events_per_customer']
        est_total = int(len(self.customers) * (lo + hi) / 2)
        report_every = max(1, est_total // 200)

        event_id_counter = 1
        event_count = 0

        for customer in self.customers:
            num_events = random.randint(*DATA_CONFIG['events_per_customer'])
            
            for _ in range(num_events):
                event_timestamp = datetime.now() - timedelta(days=random.randint(0, 180))
                entity_type = random.choice(VALID_VALUES['entity_type'])
                
                # Determine entity_id based on entity_type
                entity_id = ""
                if entity_type == 'Customer':
                    entity_id = customer['customer_id']
                elif entity_type == 'Account':
                    customer_accounts = [a for a in self.accounts if a['customer_id'] == customer['customer_id']]
                    entity_id = random.choice(customer_accounts)['account_id'] if customer_accounts else customer['customer_id']
                elif entity_type == 'Transaction':
                    # Get accounts for this customer, then transactions
                    customer_accounts = [a for a in self.accounts if a['customer_id'] == customer['customer_id']]
                    if customer_accounts:
                        customer_txns = [t for t in self.transactions 
                                       if t['account_id'] in [a['account_id'] for a in customer_accounts]]
                        entity_id = random.choice(customer_txns)['transaction_id'] if customer_txns else customer['customer_id']
                    else:
                        entity_id = customer['customer_id']
                elif entity_type == 'Policy':
                    customer_policies = [p for p in self.policies if p['customer_id'] == customer['customer_id']]
                    entity_id = random.choice(customer_policies)['policy_id'] if customer_policies else customer['customer_id']
                elif entity_type == 'Claim':
                    customer_policies = [p for p in self.policies if p['customer_id'] == customer['customer_id']]
                    if customer_policies:
                        customer_claims = [c for c in self.claims 
                                        if c['policy_id'] in [p['policy_id'] for p in customer_policies]]
                        entity_id = random.choice(customer_claims)['claim_id'] if customer_claims else customer['customer_id']
                    else:
                        entity_id = customer['customer_id']
                
                event = {
                    'event_id': f"EVT{str(event_id_counter).zfill(8)}",      # PK
                    'event_type': random.choice(VALID_VALUES['event_type']),
                    'entity_type': entity_type,
                    'entity_id': entity_id,                                  # Loose FK (references various tables)
                    'event_timestamp': event_timestamp.strftime("%Y-%m-%d %H:%M:%S"),
                    'user_id': f"USER{random.randint(100, 999)}" if random.random() > 0.2 else "SYSTEM",
                    'action': fake.sentence(nb_words=6),
                }
                self.events.append(event)
                event_count += 1
                event_id_counter += 1
                if event_count % report_every == 0:
                    self._progress("EVENTS", event_count, est_total, phase_start)

        self._progress("EVENTS", event_count, est_total, phase_start)
        print()  # close the progress line before save output
        self.save_to_csv('events', self.events)
        self._finish_phase("EVENTS", event_count, phase_start)
        return event_count
    
    # ========================================================================
    # VALIDATION METHODS
    # ========================================================================
    
    def validate_primary_keys(self):
        """Validate all PKs are unique"""
        print("\nValidating PRIMARY KEYS...")
        
        validations = {
            'customers': (self.customers, 'customer_id'),
            'accounts': (self.accounts, 'account_id'),
            'transactions': (self.transactions, 'transaction_id'),
            'policies': (self.policies, 'policy_id'),
            'claims': (self.claims, 'claim_id'),
            'providers': (self.providers, 'provider_id'),
            'events': (self.events, 'event_id'),
        }
        
        for table_name, (data, pk_column) in validations.items():
            pk_values = [record[pk_column] for record in data]
            unique_pks = len(set(pk_values))
            total_pks = len(pk_values)
            
            is_valid = unique_pks == total_pks
            details = f"{unique_pks}/{total_pks} unique"
            self.quality_report.add_check(f"PK Uniqueness ({table_name})", is_valid, details)
            
            if not is_valid:
                duplicates = total_pks - unique_pks
                self.log_error(f"{table_name}: {duplicates} duplicate PKs found")
    
    def validate_foreign_keys(self):
        """Validate all FKs reference valid PKs"""
        print("\nValidating FOREIGN KEYS...")
        
        # Build PK sets for quick lookup
        customer_pks = {c['customer_id'] for c in self.customers}
        account_pks = {a['account_id'] for a in self.accounts}
        policy_pks = {p['policy_id'] for p in self.policies}
        provider_pks = {p['provider_id'] for p in self.providers}
        
        # Validate ACCOUNTS.customer_id -> CUSTOMERS.customer_id
        orphaned_accounts = sum(1 for a in self.accounts if a['customer_id'] not in customer_pks)
        is_valid = orphaned_accounts == 0
        self.quality_report.add_check(
            "FK: accounts.customer_id -> customers.customer_id",
            is_valid,
            f"{len(self.accounts) - orphaned_accounts}/{len(self.accounts)} valid"
        )
        if orphaned_accounts > 0:
            self.log_error(f"Accounts: {orphaned_accounts} orphaned records")
        
        # Validate TRANSACTIONS.account_id -> ACCOUNTS.account_id
        orphaned_txns_account = sum(1 for t in self.transactions if t['account_id'] not in account_pks)
        is_valid = orphaned_txns_account == 0
        self.quality_report.add_check(
            "FK: transactions.account_id -> accounts.account_id",
            is_valid,
            f"{len(self.transactions) - orphaned_txns_account}/{len(self.transactions)} valid"
        )
        if orphaned_txns_account > 0:
            self.log_error(f"Transactions: {orphaned_txns_account} orphaned by account_id")
        
        # Validate TRANSACTIONS.customer_id -> CUSTOMERS.customer_id
        orphaned_txns_customer = sum(1 for t in self.transactions if t['customer_id'] not in customer_pks)
        is_valid = orphaned_txns_customer == 0
        self.quality_report.add_check(
            "FK: transactions.customer_id -> customers.customer_id",
            is_valid,
            f"{len(self.transactions) - orphaned_txns_customer}/{len(self.transactions)} valid"
        )
        if orphaned_txns_customer > 0:
            self.log_error(f"Transactions: {orphaned_txns_customer} orphaned by customer_id")
        
        # Validate POLICIES.customer_id -> CUSTOMERS.customer_id
        orphaned_policies = sum(1 for p in self.policies if p['customer_id'] not in customer_pks)
        is_valid = orphaned_policies == 0
        self.quality_report.add_check(
            "FK: policies.customer_id -> customers.customer_id",
            is_valid,
            f"{len(self.policies) - orphaned_policies}/{len(self.policies)} valid"
        )
        if orphaned_policies > 0:
            self.log_error(f"Policies: {orphaned_policies} orphaned records")
        
        # Validate CLAIMS.policy_id -> POLICIES.policy_id
        orphaned_claims_policy = sum(1 for c in self.claims if c['policy_id'] not in policy_pks)
        is_valid = orphaned_claims_policy == 0
        self.quality_report.add_check(
            "FK: claims.policy_id -> policies.policy_id",
            is_valid,
            f"{len(self.claims) - orphaned_claims_policy}/{len(self.claims)} valid"
        )
        if orphaned_claims_policy > 0:
            self.log_error(f"Claims: {orphaned_claims_policy} orphaned by policy_id")
        
        # Validate CLAIMS.customer_id -> CUSTOMERS.customer_id
        orphaned_claims_customer = sum(1 for c in self.claims if c['customer_id'] not in customer_pks)
        is_valid = orphaned_claims_customer == 0
        self.quality_report.add_check(
            "FK: claims.customer_id -> customers.customer_id",
            is_valid,
            f"{len(self.claims) - orphaned_claims_customer}/{len(self.claims)} valid"
        )
        if orphaned_claims_customer > 0:
            self.log_error(f"Claims: {orphaned_claims_customer} orphaned by customer_id")
        
        # Validate CLAIMS.provider_id -> PROVIDERS.provider_id (nullable FK)
        claims_with_provider = sum(1 for c in self.claims if c['provider_id'] != "")
        orphaned_claims_provider = sum(1 for c in self.claims 
                                       if c['provider_id'] != "" and c['provider_id'] not in provider_pks)
        is_valid = orphaned_claims_provider == 0
        details = f"{claims_with_provider} with provider, {orphaned_claims_provider} orphaned"
        self.quality_report.add_check(
            "FK: claims.provider_id -> providers.provider_id (nullable)",
            is_valid,
            details
        )
        if orphaned_claims_provider > 0:
            self.log_error(f"Claims: {orphaned_claims_provider} invalid provider_ids")
    
    def validate_data_types(self):
        """Validate data types and formats"""
        print("\nValidating DATA TYPES...")
        
        # Validate customer dates
        valid_dates = all(self._is_valid_date(c['date_of_birth']) for c in self.customers)
        self.quality_report.add_check(
            "Date Format: customers.date_of_birth (YYYY-MM-DD)",
            valid_dates,
            f"{len(self.customers)} records checked"
        )
        
        # Validate amounts
        valid_balances = all(float(a['balance']) >= 0 for a in self.accounts)
        self.quality_report.add_check(
            "Amount Validation: accounts.balance >= 0",
            valid_balances,
            f"{len(self.accounts)} accounts checked"
        )
        
        valid_premiums = all(float(p['premium_amount']) > 0 for p in self.policies)
        self.quality_report.add_check(
            "Amount Validation: policies.premium_amount > 0",
            valid_premiums,
            f"{len(self.policies)} policies checked"
        )
        
        valid_claim_amounts = all(float(c['claim_amount']) > 0 for c in self.claims)
        self.quality_report.add_check(
            "Amount Validation: claims.claim_amount > 0",
            valid_claim_amounts,
            f"{len(self.claims)} claims checked"
        )
    
    def validate_business_rules(self):
        """Validate business rules"""
        print("\nValidating BUSINESS RULES...")
        
        # Rule: transaction_date not in future
        future_txns = sum(1 for t in self.transactions 
                         if datetime.strptime(t['transaction_date'], "%Y-%m-%d %H:%M:%S") > datetime.now())
        is_valid = future_txns == 0
        self.quality_report.add_check(
            "Business Rule: transactions not in future",
            is_valid,
            f"{len(self.transactions)} transactions checked"
        )
        
        # Rule: submission_date >= claim_date
        invalid_claim_dates = sum(1 for c in self.claims 
                                 if datetime.strptime(c['submission_date'], "%Y-%m-%d") < 
                                    datetime.strptime(c['claim_date'], "%Y-%m-%d"))
        is_valid = invalid_claim_dates == 0
        self.quality_report.add_check(
            "Business Rule: claims.submission_date >= claims.claim_date",
            is_valid,
            f"{len(self.claims)} claims checked"
        )
        
        # Rule: policy end_date >= start_date (when not empty)
        invalid_policy_dates = sum(1 for p in self.policies 
                                  if p['end_date'] != "" and 
                                     datetime.strptime(p['end_date'], "%Y-%m-%d") < 
                                     datetime.strptime(p['start_date'], "%Y-%m-%d"))
        is_valid = invalid_policy_dates == 0
        self.quality_report.add_check(
            "Business Rule: policies.end_date >= policies.start_date",
            is_valid,
            f"{len(self.policies)} policies checked"
        )
    
    @staticmethod
    def _is_valid_date(date_string):
        """Check if date is valid YYYY-MM-DD format"""
        try:
            datetime.strptime(date_string, "%Y-%m-%d")
            return True
        except:
            return False
    
    def save_to_csv(self, file_type, data):
        """Save data to CSV with error handling"""
        if not data:
            self.log_warning(f"No data to save for {file_type}")
            return
        
        try:
            filepath = os.path.join(OUTPUT_DIR, file_type, f"{file_type}_{TIMESTAMP}.csv")
            with open(filepath, 'w', newline='', encoding='utf-8') as f:
                fieldnames = list(data[0].keys())
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(data)
            self.log_info(f"Saved: {filepath}")
        except Exception as e:
            self.log_error(f"Failed to save {file_type}: {e}")
    
    def generate_summary_report(self):
        """Generate comprehensive summary report"""
        report = {
            'generation_timestamp': datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            'total_elapsed_seconds': round(time.time() - self.start_time, 1),
            'ram_status': self._mem_status(),
            'output_directory': OUTPUT_DIR,
            'data_volumes': {
                'customers': len(self.customers),
                'accounts': len(self.accounts),
                'transactions': len(self.transactions),
                'policies': len(self.policies),
                'claims': len(self.claims),
                'providers': len(self.providers),
                'events': len(self.events),
                'total_records': (len(self.customers) + len(self.accounts) + 
                                len(self.transactions) + len(self.policies) + 
                                len(self.claims) + len(self.providers) + len(self.events))
            },
            'ratios': {
                'accounts_per_customer': round(len(self.accounts) / max(len(self.customers), 1), 2),
                'transactions_per_account': round(len(self.transactions) / max(len(self.accounts), 1), 2),
                'policies_per_customer': round(len(self.policies) / max(len(self.customers), 1), 2),
                'claims_per_policy': round(len(self.claims) / max(len(self.policies), 1), 2),
                'events_per_customer': round(len(self.events) / max(len(self.customers), 1), 2),
            },
            'quality_validation': {
                'total_checks': len(self.quality_report.checks),
                'passed_checks': sum(1 for c in self.quality_report.checks.values() if c['passed']),
                'failed_checks': sum(1 for c in self.quality_report.checks.values() if not c['passed']),
                'details': self.quality_report.checks,
            },
            'errors': self.errors,
            'warnings': self.warnings,
        }
        
        # Save report
        report_path = os.path.join(OUTPUT_DIR, f"generation_report_{TIMESTAMP}.json")
        try:
            with open(report_path, 'w') as f:
                json.dump(report, f, indent=2)
            self.log_info(f"Saved validation report: {report_path}")
        except Exception as e:
            self.log_error(f"Failed to save report: {e}")
        
        return report
    
    def print_summary(self, report):
        """Print summary to console"""
        print("\n" + "=" * 70)
        print("DATA GENERATION COMPLETE")
        print("=" * 70)

        print("\nData Volumes Generated:")
        print(f"   Customers    : {report['data_volumes']['customers']:>12,}")
        print(f"   Accounts     : {report['data_volumes']['accounts']:>12,}")
        print(f"   Transactions : {report['data_volumes']['transactions']:>12,}")
        print(f"   Policies     : {report['data_volumes']['policies']:>12,}")
        print(f"   Claims       : {report['data_volumes']['claims']:>12,}")
        print(f"   Providers    : {report['data_volumes']['providers']:>12,}")
        print(f"   Events       : {report['data_volumes']['events']:>12,}")
        print(f"   {'-' * 26}")
        print(f"   TOTAL        : {report['data_volumes']['total_records']:>12,}")

        print("\nKey Ratios:")
        print(f"   Accounts per Customer    : {report['ratios']['accounts_per_customer']}")
        print(f"   Transactions per Account : {report['ratios']['transactions_per_account']}")
        print(f"   Policies per Customer    : {report['ratios']['policies_per_customer']}")
        print(f"   Claims per Policy        : {report['ratios']['claims_per_policy']}")
        print(f"   Events per Customer      : {report['ratios']['events_per_customer']}")

        print("\nQuality Validation Results:")
        print(f"   Total Checks : {report['quality_validation']['total_checks']}")
        print(f"   Passed       : {report['quality_validation']['passed_checks']}")
        print(f"   Failed       : {report['quality_validation']['failed_checks']}")

        if report['errors']:
            print(f"\nErrors ({len(report['errors'])}):")
            for error in report['errors']:
                print(f"   - {error}")

        if report['warnings']:
            print(f"\nWarnings ({len(report['warnings'])}):")
            for warning in report['warnings']:
                print(f"   - {warning}")

        print("\nOutput Files:")
        print(f"   Directory  : {OUTPUT_DIR}/")
        print(f"   Timestamp  : {TIMESTAMP}")
        for subfolder in ['customers', 'accounts', 'transactions', 'policies', 'claims', 'providers', 'events']:
            print(f"   - {OUTPUT_DIR}/{subfolder}/{subfolder}_{TIMESTAMP}.csv")
        print(f"   - {OUTPUT_DIR}/generation_report_{TIMESTAMP}.json")

        print("\nRun Statistics:")
        print(f"   Total Records Written : {self.total_written:,}")
        print(f"   Total Time Elapsed    : {self._fmt_duration(time.time() - self.start_time)}")
        print(f"   RAM Status            : {self._mem_status()}")

        print("\n" + "=" * 70 + "\n")


def main():
    """Main execution"""
    print("\n" + "=" * 70)
    print("BFSI DATABRICKS - ENHANCED DUMMY DATA GENERATOR")
    print("   - Primary Key & Foreign Key Validation")
    print("   - Referential Integrity Checks")
    print("   - Business Rule Validation")
    print("=" * 70)
    print(f"Started at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
    
    generator = EnhancedDummyDataGenerator()
    
    try:
        # Setup
        generator.create_output_dirs()
        
        # Generate data (respecting FK dependencies)
        print("\n" + "=" * 70)
        print("PHASE 1: DATA GENERATION")
        print("=" * 70)
        generator.generate_customers()
        generator.generate_accounts()
        generator.generate_transactions()
        generator.generate_policies()
        generator.generate_providers()
        generator.generate_claims()
        generator.generate_events()
        
        # Validate
        print("\n" + "=" * 70)
        print("PHASE 2: DATA VALIDATION")
        print("=" * 70)
        generator.validate_primary_keys()
        generator.validate_foreign_keys()
        generator.validate_data_types()
        generator.validate_business_rules()
        generator.quality_report.print_report()
        
        # Report
        print("\n" + "=" * 70)
        print("PHASE 3: SUMMARY REPORT")
        print("=" * 70)
        report = generator.generate_summary_report()
        generator.print_summary(report)

        # Exit code
        if generator.quality_report.checks and all(c['passed'] for c in generator.quality_report.checks.values()):
            print("[SUCCESS] All validation checks PASSED")
            sys.exit(0)
        else:
            print("[WARNING] Some validation checks FAILED - review report above")
            sys.exit(1)

    except Exception as e:
        print(f"\n[FATAL ERROR] {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()