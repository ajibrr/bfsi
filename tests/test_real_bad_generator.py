import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "data", "raw"))

import real_bad_generator as rbg


def test_generation_passes_quality_checks(tmp_path):
    config = {
        "normal_customers": 20,
        "bad_customers": 5,
        "accounts_min": 1,
        "accounts_max": 2,
        "txns_min": 2,
        "txns_max": 4,
        "policies_min": 1,
        "policies_max": 2,
        "claims_min": 0,
        "claims_max": 2,
        "providers": 5,
        "events_min": 2,
        "events_max": 4,
    }
    gen = rbg.CombinedDataGenerator(config=config, seed=42, output_dir=str(tmp_path))
    gen.generate_customers()
    gen.generate_accounts()
    gen.generate_transactions()
    gen.generate_policies()
    gen.generate_providers()
    gen.generate_claims()
    gen.generate_events()
    gen.validate_primary_keys()
    gen.validate_foreign_keys()
    gen.validate_data_types()
    gen.validate_business_rules()
    gen.validate_quarantine_indicators()

    assert gen.quality_report.checks
    assert all(c["passed"] for c in gen.quality_report.checks.values()), gen.quality_report.checks
