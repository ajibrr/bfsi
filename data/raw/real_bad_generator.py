"""
BFSI Databricks Project - Combined Data Generator (Good + Bad Records)
Generates normal customers plus mixed-in bad (quarantine) customers in one dataset.
Includes primary key, foreign key, data type, and business rule validation.
Reports data quality results.

Usage:
    python data/raw/real_bad_generator.py [--normal-customers N] [--bad-customers N]
        [--accounts-min N --accounts-max N] [--txns-min N --txns-max N]
        [--policies-min N --policies-max N] [--claims-min N --claims-max N]
        [--providers N] [--events-min N --events-max N]
        [--output-dir PATH] [--seed N]
"""

import os
import csv
import sys
import time
import random
from datetime import datetime, timedelta
from faker import Faker
import json

# ============================================================
# CONFIGURATION - Edit these values to change data volume/scale
# ============================================================
CONFIG = {
    'normal_customers': 1000,
    'bad_customers': 50,
    'accounts_min': 1,
    'accounts_max': 3,
    'txns_min': 3,
    'txns_max': 10,
    'policies_min': 1,
    'policies_max': 3,
    'claims_min': 0,
    'claims_max': 3,
    'providers': 25,
    'events_min': 5,
    'events_max': 15,
}

OUTPUT_DIR = "generated_data"
SEED = 42
RUN_TAG = None  # None = use current month+day (MMDD)
# ============================================================

LOW_RISK_COUNTRIES = ['US', 'CA', 'UK', 'AU', 'DE', 'FR']
HIGH_RISK_COUNTRIES = ['RU', 'CN', 'IR', 'KP', 'SY', 'VE', 'CU']
QUARANTINE_REASONS = [
    'Multiple failed KYC attempts',
    'PEP (Politically Exposed Person)',
    'OFAC Sanctions Match',
    'Suspected Money Laundering',
    'Structuring Pattern Detected',
    'False Documentation',
    'High-Risk Country',
    'Unusual Activity Pattern',
]

VALID_VALUES = {
    'kyc_status': ['Verified', 'Pending', 'Rejected'],
    'account_type': ['Checking', 'Savings', 'Money Market'],
    'account_status': ['Active', 'Closed', 'Suspended', 'Frozen'],
    'transaction_type': ['Debit', 'Credit'],
    'merchant_category': ['Food & Beverage', 'Grocery', 'Gas & Fuel', 'Online Retail',
                         'Pharmacy', 'Utilities', 'Entertainment', 'Travel', 'Healthcare'],
    'policy_type': ['Life', 'Health', 'Auto', 'Home'],
    'policy_status': ['Active', 'Inactive', 'Lapsed', 'Suspended'],
    'claim_status': ['Open', 'Closed', 'Pending', 'Approved', 'Rejected', 'Denied'],
    'claim_type': ['Health', 'Auto', 'Home', 'Life'],
    'provider_type': ['Hospital', 'Clinic', 'Lab', 'Pharmacy', 'Auto Repair'],
    'risk_rating': ['Low', 'Medium', 'High', 'Critical'],
    'event_type': ['Create', 'Update', 'Delete', 'Read', 'Flag'],
    'entity_type': ['Customer', 'Account', 'Transaction', 'Policy', 'Claim'],
    'currency': ['USD', 'EUR', 'GBP', 'CAD'],
}


class DataQualityReport:
    def __init__(self):
        self.checks = {}

    def add_check(self, check_name, passed, details=""):
        self.checks[check_name] = {
            'passed': passed,
            'details': details,
            'status': '[PASS]' if passed else '[FAIL]',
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


class CombinedDataGenerator:
    def __init__(self, config=None, seed=None, output_dir="data/raw", run_tag=None):
        self.config = config or {}
        self.output_dir = output_dir
        self.seed = seed
        self.run_tag = run_tag if run_tag is not None else datetime.now().strftime("%m%d")
        self.fake = Faker()
        if seed is not None:
            random.seed(seed)
            Faker.seed(seed)
            self.fake.seed_instance(seed)

        self.customers = []
        self.accounts = []
        self.policies = []
        self.claims = []
        self.providers = []

        # High-volume tables are streamed to disk; keep only counts and key sets.
        self.transaction_count = 0
        self.transaction_ids = set()
        self.event_count = 0
        self.event_ids = set()

        self.quality_report = DataQualityReport()
        self.errors = []
        self.warnings = []
        self.start_time = time.time()
        self.total_written = 0

        self._ensure_dirs()

    def _ensure_dirs(self):
        subdirs = ['customers', 'accounts', 'transactions', 'policies',
                   'claims', 'providers', 'events']
        try:
            for subdir in subdirs:
                path = os.path.join(self.output_dir, subdir)
                os.makedirs(path, exist_ok=True)
        except Exception as e:
            self.log_error(f"Failed to create directories: {e}")
            raise

    def log_error(self, msg):
        self.errors.append(msg)
        print(f"[ERROR] {msg}")

    def log_warning(self, msg):
        self.warnings.append(msg)
        print(f"[WARN]  {msg}")

    def log_info(self, msg):
        print(f"[INFO]  {msg}")

    @staticmethod
    def _fmt_duration(seconds):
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
        try:
            import psutil
            proc_rss = psutil.Process().memory_info().rss
            vm = psutil.virtual_memory()
            return (f"RAM proc {proc_rss / 1024**3:5.2f}GB | "
                    f"sys {vm.used / 1024**3:.1f}/{vm.total / 1024**3:.1f}GB ({vm.percent:.0f}%)")
        except Exception:
            try:
                import resource
                peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                peak_gb = peak / 1024**3 if sys.platform == "darwin" else peak / 1024**2
                return f"RAM proc peak {peak_gb:5.2f}GB"
            except Exception:
                return "RAM info unavailable"

    def _progress(self, phase, done, est_total, phase_start):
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

    def cfg(self, key, default=None):
        return self.config.get(key, default)

    def is_bad_customer(self, customer):
        return customer.get('kyc_status') == 'Rejected' or customer.get('risk_score', 0) > 60

    def generate_customers(self):
        print("\nGenerating CUSTOMERS (normal + bad mixed)...")
        phase_start = time.time()
        normal_count = self.cfg('normal_customers', 10000)
        bad_count = self.cfg('bad_customers', 500)
        est_total = normal_count + bad_count

        for i in range(normal_count):
            dob = self.fake.date_of_birth(minimum_age=18, maximum_age=80)
            self.customers.append({
                'customer_id': f"C{self.run_tag}{i+1:06d}",
                'first_name': self.fake.first_name(),
                'last_name': self.fake.last_name(),
                'email': self.fake.email(),
                'phone': self.fake.phone_number()[:20],
                'date_of_birth': dob.strftime("%Y-%m-%d"),
                'address': self.fake.street_address(),
                'city': self.fake.city(),
                'state': self.fake.state_abbr(),
                'country': random.choice(LOW_RISK_COUNTRIES),
                'kyc_status': random.choice(['Verified', 'Verified', 'Verified', 'Pending']),
                'risk_score': random.randint(0, 40),
                'is_quarantined': False,
                'quarantine_flag': None,
            })

        offset = normal_count
        for j in range(bad_count):
            cust_num = offset + j + 1
            self.customers.append({
                'customer_id': f"C{self.run_tag}{cust_num:06d}",
                'first_name': self.fake.first_name(),
                'last_name': self.fake.last_name(),
                'email': self.fake.email(),
                'phone': self.fake.phone_number()[:20],
                'date_of_birth': self.fake.date_of_birth(minimum_age=18, maximum_age=85).isoformat(),
                'address': self.fake.street_address(),
                'city': self.fake.city(),
                'state': self.fake.state_abbr(),
                'country': random.choice(HIGH_RISK_COUNTRIES),
                'kyc_status': random.choice(['Rejected', 'Rejected', 'Rejected', 'Pending', 'Pending']),
                'risk_score': random.randint(70, 100),
                'is_quarantined': False,
                'quarantine_flag': random.choice(QUARANTINE_REASONS),
            })

        random.shuffle(self.customers)
        self._progress("CUSTOMERS", len(self.customers), est_total, phase_start)
        print()
        self._write_csv('customers', self.customers)
        self._finish_phase("CUSTOMERS", len(self.customers), phase_start)

    def generate_accounts(self):
        print("\nGenerating ACCOUNTS with FK -> CUSTOMERS...")
        phase_start = time.time()
        lo = self.cfg('accounts_min', 2)
        hi = self.cfg('accounts_max', 4)
        est_total = int(len(self.customers) * (lo + hi) / 2)
        report_every = max(1, est_total // 200)

        account_id_counter = 1
        account_count = 0
        for customer in self.customers:
            bad = self.is_bad_customer(customer)
            num_accounts = random.randint(lo, hi)
            for _ in range(num_accounts):
                account = {
                    'account_id': f"A{self.run_tag}{account_id_counter:07d}",
                    'customer_id': customer['customer_id'],
                    'account_type': random.choice(VALID_VALUES['account_type']),
                    'account_number': f"****{random.randint(1000, 9999)}",
                    'balance': round(random.uniform(100, 100000), 2),
                    'currency': random.choice(VALID_VALUES['currency']),
                    'opened_date': (datetime.now() - timedelta(days=random.randint(30, 3650))).date().isoformat(),
                    'status': (random.choice(['Frozen', 'Suspended', 'Active']) if bad
                               else random.choice(['Active', 'Closed', 'Suspended'])),
                    'risk_score': min(100, max(0, customer['risk_score'] + random.randint(-10, 20))),
                }
                self.accounts.append(account)
                account_count += 1
                account_id_counter += 1
                if account_count % report_every == 0:
                    self._progress("ACCOUNTS", account_count, est_total, phase_start)

        self._progress("ACCOUNTS", account_count, est_total, phase_start)
        print()
        self._write_csv('accounts', self.accounts)
        self._finish_phase("ACCOUNTS", account_count, phase_start)

    def generate_transactions(self):
        print("\nGenerating TRANSACTIONS (streamed) with FKs -> ACCOUNTS, CUSTOMERS...")
        phase_start = time.time()
        lo = self.cfg('txns_min', 10)
        hi = self.cfg('txns_max', 25)
        est_total = int(len(self.accounts) * (lo + hi) / 2)
        report_every = max(1, est_total // 200)

        txn_id_counter = 1
        txn_count = 0
        cust_map = {c['customer_id']: c for c in self.customers}
        fieldnames = ['transaction_id', 'account_id', 'customer_id', 'transaction_type',
                      'amount', 'transaction_date', 'merchant_name', 'merchant_category',
                      'merchant_location', 'description']

        filepath = os.path.join(self.output_dir, 'transactions', f"transactions_{self._timestamp()}.csv")
        with open(filepath, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for account in self.accounts:
                customer = cust_map[account['customer_id']]
                bad = self.is_bad_customer(customer)
                num_txns = random.randint(lo, hi)
                for _ in range(num_txns):
                    txn_date = datetime.now() - timedelta(days=random.randint(0, 90))
                    transaction = {
                        'transaction_id': f"TXN{self.run_tag}{txn_id_counter:09d}",
                        'account_id': account['account_id'],
                        'customer_id': account['customer_id'],
                        'transaction_type': random.choice(VALID_VALUES['transaction_type']),
                        'amount': (round(random.uniform(5000, 50000), 2) if bad
                                   else round(random.uniform(10, 5000), 2)),
                        'transaction_date': txn_date.strftime("%Y-%m-%d %H:%M:%S"),
                        'merchant_name': (random.choice(['Wire Service', 'Offshore Bank', 'Exchange']) if bad
                                         else (self.fake.company() if random.random() > 0.3 else "ATM Withdrawal")),
                        'merchant_category': (random.choice(['High Risk', 'Unregulated']) if bad
                                             else random.choice(VALID_VALUES['merchant_category'])),
                        'merchant_location': (random.choice(HIGH_RISK_COUNTRIES) if bad
                                             else f"{self.fake.city()}, {self.fake.state_abbr()}"),
                        'description': self.fake.sentence(nb_words=4),
                    }
                    writer.writerow(transaction)
                    self.transaction_ids.add(transaction['transaction_id'])
                    txn_count += 1
                    txn_id_counter += 1
                    if txn_count % report_every == 0:
                        self._progress("TRANSACTIONS", txn_count, est_total, phase_start)
                        f.flush()

        self.transaction_count = txn_count
        self._progress("TRANSACTIONS", txn_count, est_total, phase_start)
        print()
        self.total_written += txn_count
        self._finish_phase("TRANSACTIONS", txn_count, phase_start)
        self.log_info(f"Saved: {filepath}")

    def generate_policies(self):
        print("\nGenerating POLICIES with FK -> CUSTOMERS...")
        phase_start = time.time()
        lo = self.cfg('policies_min', 1)
        hi = self.cfg('policies_max', 3)
        est_total = int(len(self.customers) * (lo + hi) / 2)
        report_every = max(1, est_total // 200)

        policy_id_counter = 1
        policy_count = 0
        for customer in self.customers:
            bad = self.is_bad_customer(customer)
            num_policies = random.randint(lo, hi)
            for _ in range(num_policies):
                start_date = datetime.now() - timedelta(days=random.randint(30, 2000))
                end_date = None
                status = random.choice(VALID_VALUES['policy_status'])
                if status == 'Lapsed' or random.random() > 0.7:
                    end_date = (start_date + timedelta(days=random.randint(365, 1825))).strftime("%Y-%m-%d")
                if bad:
                    status = random.choice(['Suspended', 'Active'])
                policy = {
                    'policy_id': f"P{self.run_tag}{policy_id_counter:07d}",
                    'customer_id': customer['customer_id'],
                    'policy_type': random.choice(VALID_VALUES['policy_type']),
                    'policy_number': f"POL-{random.randint(2018, 2026)}-{random.randint(1000, 9999)}",
                    'premium_amount': round(random.uniform(50, 500), 2),
                    'start_date': start_date.strftime("%Y-%m-%d"),
                    'end_date': end_date if end_date else "",
                    'status': status,
                    'risk_score': min(100, max(0, customer['risk_score'] + random.randint(-5, 15))),
                }
                self.policies.append(policy)
                policy_count += 1
                policy_id_counter += 1
                if policy_count % report_every == 0:
                    self._progress("POLICIES", policy_count, est_total, phase_start)

        self._progress("POLICIES", policy_count, est_total, phase_start)
        print()
        self._write_csv('policies', self.policies)
        self._finish_phase("POLICIES", policy_count, phase_start)

    def generate_providers(self):
        print("\nGenerating PROVIDERS (reference data)...")
        phase_start = time.time()
        count = self.cfg('providers', 200)
        est_total = count
        report_every = max(1, est_total // 200)

        for i in range(count):
            provider = {
                'provider_id': f"PRV{self.run_tag}{i+1:04d}",
                'provider_name': self.fake.company(),
                'provider_type': random.choice(VALID_VALUES['provider_type']),
                'location': self.fake.street_address(),
                'city': self.fake.city(),
                'country': 'US',
                'risk_rating': random.choice(VALID_VALUES['risk_rating']),
            }
            self.providers.append(provider)
            if (i + 1) % report_every == 0:
                self._progress("PROVIDERS", i + 1, est_total, phase_start)

        self._progress("PROVIDERS", len(self.providers), est_total, phase_start)
        print()
        self._write_csv('providers', self.providers)
        self._finish_phase("PROVIDERS", len(self.providers), phase_start)

    def generate_claims(self):
        print("\nGenerating CLAIMS with FKs -> POLICIES, CUSTOMERS, PROVIDERS...")
        phase_start = time.time()
        lo = self.cfg('claims_min', 0)
        hi = self.cfg('claims_max', 3)
        est_total = int(len(self.policies) * (lo + hi) / 2) if hi > 0 else len(self.policies)
        report_every = max(1, est_total // 200) if est_total > 0 else 1

        claim_id_counter = 1
        claim_count = 0
        cust_map = {c['customer_id']: c for c in self.customers}
        for policy in self.policies:
            customer = cust_map[policy['customer_id']]
            bad = self.is_bad_customer(customer)
            num_claims = (random.randint(0, 5) if bad else random.randint(lo, hi)) if hi > 0 else 0
            for _ in range(num_claims):
                claim_date = datetime.now() - timedelta(days=random.randint(1, 180))
                submission_date = claim_date + timedelta(days=random.randint(0, 7))
                provider_id = ""
                if random.random() > 0.3 and self.providers:
                    provider_id = random.choice(self.providers)['provider_id']
                claim = {
                    'claim_id': f"CL{self.run_tag}{claim_id_counter:07d}",
                    'policy_id': policy['policy_id'],
                    'customer_id': policy['customer_id'],
                    'claim_amount': round(random.uniform(100, 50000), 2),
                    'claim_date': claim_date.strftime("%Y-%m-%d"),
                    'submission_date': submission_date.strftime("%Y-%m-%d"),
                    'claim_status': (random.choice(['Denied', 'Rejected', 'Closed']) if bad
                                    else random.choice(['Closed', 'Approved', 'Pending'])),
                    'claim_type': policy['policy_type'],
                    'provider_id': provider_id,
                    'fraud_flag': bool(bad and random.random() > 0.5),
                }
                self.claims.append(claim)
                claim_count += 1
                claim_id_counter += 1
                if claim_count % report_every == 0:
                    self._progress("CLAIMS", claim_count, est_total, phase_start)

        self._progress("CLAIMS", claim_count, max(est_total, 1), phase_start)
        print()
        self._write_csv('claims', self.claims)
        self._finish_phase("CLAIMS", claim_count, phase_start)

    def generate_events(self):
        print("\nGenerating EVENTS (streamed) audit log...")
        phase_start = time.time()
        lo = self.cfg('events_min', 10)
        hi = self.cfg('events_max', 25)
        est_total = int(len(self.customers) * (lo + hi) / 2)
        report_every = max(1, est_total // 200)

        event_id_counter = 1
        event_count = 0
        account_ids_by_customer = {}
        for a in self.accounts:
            account_ids_by_customer.setdefault(a['customer_id'], []).append(a['account_id'])

        fieldnames = ['event_id', 'event_type', 'entity_type', 'entity_id',
                      'event_timestamp', 'user_id', 'action']

        filepath = os.path.join(self.output_dir, 'events', f"events_{self._timestamp()}.csv")
        with open(filepath, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for customer in self.customers:
                bad = self.is_bad_customer(customer)
                num_events = random.randint(lo, hi)
                for _ in range(num_events):
                    event_timestamp = datetime.now() - timedelta(days=random.randint(0, 180))
                    entity_type = random.choice(VALID_VALUES['entity_type'])
                    entity_id = customer['customer_id']
                    if entity_type == 'Account' and account_ids_by_customer.get(customer['customer_id']):
                        entity_id = random.choice(account_ids_by_customer[customer['customer_id']])
                    event = {
                        'event_id': f"EVT{self.run_tag}{event_id_counter:08d}",
                        'event_type': random.choice(VALID_VALUES['event_type']),
                        'entity_type': entity_type,
                        'entity_id': entity_id,
                        'event_timestamp': event_timestamp.strftime("%Y-%m-%d %H:%M:%S"),
                        'user_id': f"USER{random.randint(100, 999)}",
                        'action': (random.choice(['Flag', 'Escalate', 'Investigate', 'Review']) if bad
                                   else random.choice(['Login', 'Create Record', 'Update Record', 'Review'])),
                    }
                    writer.writerow(event)
                    self.event_ids.add(event['event_id'])
                    event_count += 1
                    event_id_counter += 1
                    if event_count % report_every == 0:
                        self._progress("EVENTS", event_count, est_total, phase_start)
                        f.flush()

        self.event_count = event_count
        self._progress("EVENTS", event_count, est_total, phase_start)
        print()
        self.total_written += event_count
        self._finish_phase("EVENTS", event_count, phase_start)
        self.log_info(f"Saved: {filepath}")

    def _timestamp(self):
        return datetime.now().strftime("%Y%m%d")

    def _write_csv(self, file_type, data):
        if not data:
            self.log_warning(f"No data to save for {file_type}")
            return
        timestamp = self._timestamp()
        filepath = os.path.join(self.output_dir, file_type, f"{file_type}_{timestamp}.csv")
        try:
            with open(filepath, 'w', newline='', encoding='utf-8') as f:
                fieldnames = list(data[0].keys())
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                # Write in chunks to reduce memory pressure
                chunk_size = 10000
                for i in range(0, len(data), chunk_size):
                    writer.writerows(data[i:i + chunk_size])
                    f.flush()
            self.log_info(f"Saved: {filepath}")
        except Exception as e:
            self.log_error(f"Failed to save {file_type}: {e}")

    def validate_primary_keys(self):
        print("\nValidating PRIMARY KEYS...")
        validations = {
            'customers': (self.customers, 'customer_id'),
            'accounts': (self.accounts, 'account_id'),
            'policies': (self.policies, 'policy_id'),
            'claims': (self.claims, 'claim_id'),
            'providers': (self.providers, 'provider_id'),
        }
        for table_name, (data, pk_column) in validations.items():
            pk_values = [record[pk_column] for record in data]
            unique_pks = len(set(pk_values))
            total_pks = len(pk_values)
            is_valid = unique_pks == total_pks
            details = f"{unique_pks}/{total_pks} unique"
            self.quality_report.add_check(f"PK Uniqueness ({table_name})", is_valid, details)
            if not is_valid:
                self.log_error(f"{table_name}: {total_pks - unique_pks} duplicate PKs found")

        # Streamed tables
        self.quality_report.add_check(
            "PK Uniqueness (transactions)", len(self.transaction_ids) == self.transaction_count,
            f"{len(self.transaction_ids)}/{self.transaction_count} unique")
        self.quality_report.add_check(
            "PK Uniqueness (events)", len(self.event_ids) == self.event_count,
            f"{len(self.event_ids)}/{self.event_count} unique")

    def validate_foreign_keys(self):
        print("\nValidating FOREIGN KEYS...")
        customer_pks = {c['customer_id'] for c in self.customers}
        account_pks = {a['account_id'] for a in self.accounts}
        policy_pks = {p['policy_id'] for p in self.policies}
        provider_pks = {p['provider_id'] for p in self.providers}

        orphaned_accounts = sum(1 for a in self.accounts if a['customer_id'] not in customer_pks)
        self.quality_report.add_check(
            "FK: accounts.customer_id -> customers.customer_id",
            orphaned_accounts == 0,
            f"{len(self.accounts) - orphaned_accounts}/{len(self.accounts)} valid")
        if orphaned_accounts:
            self.log_error(f"Accounts: {orphaned_accounts} orphaned records")

        orphaned_policies = sum(1 for p in self.policies if p['customer_id'] not in customer_pks)
        self.quality_report.add_check(
            "FK: policies.customer_id -> customers.customer_id",
            orphaned_policies == 0,
            f"{len(self.policies) - orphaned_policies}/{len(self.policies)} valid")
        if orphaned_policies:
            self.log_error(f"Policies: {orphaned_policies} orphaned records")

        orphaned_claims_policy = sum(1 for c in self.claims if c['policy_id'] not in policy_pks)
        self.quality_report.add_check(
            "FK: claims.policy_id -> policies.policy_id",
            orphaned_claims_policy == 0,
            f"{len(self.claims) - orphaned_claims_policy}/{len(self.claims)} valid")
        if orphaned_claims_policy:
            self.log_error(f"Claims: {orphaned_claims_policy} orphaned by policy_id")

        orphaned_claims_customer = sum(1 for c in self.claims if c['customer_id'] not in customer_pks)
        self.quality_report.add_check(
            "FK: claims.customer_id -> customers.customer_id",
            orphaned_claims_customer == 0,
            f"{len(self.claims) - orphaned_claims_customer}/{len(self.claims)} valid")
        if orphaned_claims_customer:
            self.log_error(f"Claims: {orphaned_claims_customer} orphaned by customer_id")

        claims_with_provider = sum(1 for c in self.claims if c['provider_id'] != "")
        orphaned_claims_provider = sum(1 for c in self.claims
                                       if c['provider_id'] != "" and c['provider_id'] not in provider_pks)
        self.quality_report.add_check(
            "FK: claims.provider_id -> providers.provider_id (nullable)",
            orphaned_claims_provider == 0,
            f"{claims_with_provider} with provider, {orphaned_claims_provider} orphaned")
        if orphaned_claims_provider:
            self.log_error(f"Claims: {orphaned_claims_provider} invalid provider_ids")

    def validate_data_types(self):
        print("\nValidating DATA TYPES...")
        valid_dates = all(self._is_valid_date(c['date_of_birth']) for c in self.customers)
        self.quality_report.add_check(
            "Date Format: customers.date_of_birth (YYYY-MM-DD)",
            valid_dates,
            f"{len(self.customers)} records checked")

        valid_balances = all(float(a['balance']) >= 0 for a in self.accounts)
        self.quality_report.add_check(
            "Amount Validation: accounts.balance >= 0",
            valid_balances,
            f"{len(self.accounts)} accounts checked")

        valid_premiums = all(float(p['premium_amount']) > 0 for p in self.policies)
        self.quality_report.add_check(
            "Amount Validation: policies.premium_amount > 0",
            valid_premiums,
            f"{len(self.policies)} policies checked")

        valid_claim_amounts = all(float(c['claim_amount']) > 0 for c in self.claims)
        self.quality_report.add_check(
            "Amount Validation: claims.claim_amount > 0",
            valid_claim_amounts,
            f"{len(self.claims)} claims checked")

    def validate_business_rules(self):
        print("\nValidating BUSINESS RULES...")
        invalid_claim_dates = sum(1 for c in self.claims
                                 if datetime.strptime(c['submission_date'], "%Y-%m-%d") <
                                    datetime.strptime(c['claim_date'], "%Y-%m-%d"))
        self.quality_report.add_check(
            "Business Rule: claims.submission_date >= claims.claim_date",
            invalid_claim_dates == 0,
            f"{len(self.claims)} claims checked")

        invalid_policy_dates = sum(1 for p in self.policies
                                  if p['end_date'] != "" and
                                     datetime.strptime(p['end_date'], "%Y-%m-%d") <
                                     datetime.strptime(p['start_date'], "%Y-%m-%d"))
        self.quality_report.add_check(
            "Business Rule: policies.end_date >= policies.start_date",
            invalid_policy_dates == 0,
            f"{len(self.policies)} policies checked")

    def validate_quarantine_indicators(self):
        print("\nValidating QUARANTINE INDICATORS...")
        bad_customers = [c for c in self.customers if self.is_bad_customer(c)]
        bad_ok = all(
            c['risk_score'] >= 70 and (c['country'] in HIGH_RISK_COUNTRIES or c['kyc_status'] == 'Rejected')
            for c in bad_customers)
        self.quality_report.add_check(
            "Quarantine: bad customers have high risk indicators",
            bad_ok,
            f"{len(bad_customers)} bad customers checked")

        normal_customers = [c for c in self.customers if not self.is_bad_customer(c)]
        normal_ok = all(
            c['risk_score'] <= 40 and c['country'] in LOW_RISK_COUNTRIES and c['kyc_status'] != 'Rejected'
            for c in normal_customers)
        self.quality_report.add_check(
            "Quarantine: normal customers have low risk indicators",
            normal_ok,
            f"{len(normal_customers)} normal customers checked")

    @staticmethod
    def _is_valid_date(date_string):
        try:
            datetime.strptime(date_string, "%Y-%m-%d")
            return True
        except Exception:
            return False

    def generate_summary_report(self):
        total_records = (len(self.customers) + len(self.accounts) +
                        self.transaction_count + len(self.policies) +
                        len(self.claims) + len(self.providers) + self.event_count)
        report = {
            'generation_timestamp': datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            'seed': self.seed,
            'output_directory': self.output_dir,
            'data_volumes': {
                'customers': len(self.customers),
                'normal_customers': self.cfg('normal_customers', 10000),
                'bad_customers': self.cfg('bad_customers', 500),
                'accounts': len(self.accounts),
                'transactions': self.transaction_count,
                'policies': len(self.policies),
                'claims': len(self.claims),
                'providers': len(self.providers),
                'events': self.event_count,
                'total_records': total_records,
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
        timestamp = datetime.now().strftime("%Y%m%d")
        report_path = os.path.join(self.output_dir, f"generation_report_{timestamp}.json")
        try:
            with open(report_path, 'w') as f:
                json.dump(report, f, indent=2)
            self.log_info(f"Saved validation report: {report_path}")
        except Exception as e:
            self.log_error(f"Failed to save report: {e}")
        return report

    def print_summary(self, report):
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
        print("\n" + "=" * 70 + "\n")


def main():
    print("\n" + "=" * 70)
    print("BFSI DATABRICKS - COMBINED DATA GENERATOR (GOOD + BAD)")
    print("=" * 70)
    print(f"Started at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")

    generator = CombinedDataGenerator(config=CONFIG, seed=SEED, output_dir=OUTPUT_DIR,
                                     run_tag=RUN_TAG)

    try:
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

        print("\n" + "=" * 70)
        print("PHASE 2: DATA VALIDATION")
        print("=" * 70)
        generator.validate_primary_keys()
        generator.validate_foreign_keys()
        generator.validate_data_types()
        generator.validate_business_rules()
        generator.validate_quarantine_indicators()
        generator.quality_report.print_report()

        print("\n" + "=" * 70)
        print("PHASE 3: SUMMARY REPORT")
        print("=" * 70)
        report = generator.generate_summary_report()
        generator.print_summary(report)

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
