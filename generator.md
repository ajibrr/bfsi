# Data Generator Comparison

## Files Compared

- `data/raw/generate_dummy_data.py`
- `data/raw/qarantine.py`
- `data/raw/updated_generator_data.py`

## Quick Comparison

| Area | generate_dummy_data.py | qarantine.py | updated_generator_data.py |
|---|---|---|---|
| Scale | Small (100 customers) | Large (25,000 + 500 bad) | Large (10,000 customers) |
| Bad/quarantine records | No | Yes, mixed into main data | No |
| Referential integrity checks | No | No | Yes (PK and FK) |
| Business rule checks | No | No | Yes |
| Data quality report | No | No | Yes |
| Progress reporting | No | Basic prints | Detailed progress, ETA, RAM |
| Output path | `data/raw` | `/dbfs/data/raw` | `data/raw` |
| Providers generated | Yes (50) | No | Yes (200) |
| Extra columns (risk_score, quarantine_flag) | No | Yes | No |
| Code quality | Simple, clean | Messy, duplicate prints, inconsistent config | More robust but large |

## Notes

- `generate_dummy_data.py` is the simplest. Use it for quick tests and small datasets.
- `qarantine.py` mixes 500 bad customers into 25,000 normal customers to test quarantine rules. Its config says 1 customer but summary says 25,000, so it is inconsistent. It also lacks providers and validation.
- `updated_generator_data.py` is the most production-like. It validates keys and business rules and reports data quality. It does not include quarantine or bad records.

## New Combined Script

- `data/raw/real_bad_generator.py` combines good and bad records in one dataset.
- It includes primary key, foreign key, data type, and business rule validation.
- It reports data quality results.
- Use this script instead of running the two separate scripts.

## Recommendation

- Use `updated_generator_data.py` for main data generation.
- Use `qarantine.py` only to test quarantine rules, after fixing its config and output path.
- Keep `generate_dummy_data.py` for small local tests.