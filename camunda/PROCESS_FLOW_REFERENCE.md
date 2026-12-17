# BFSI Medallion Architecture - Camunda Process Flow Reference

## Quick Start

1. **Deploy BPMN** to Camunda
2. **Start Worker** (listens for external tasks)
3. **Start Process Instance** via API or UI
4. **Monitor** via Cockpit Dashboard
5. **View Results** in Silver/Gold layers

---

## Complete Process Flow

```
╔════════════════════════════════════════════════════════════════════════════╗
║                    BFSI MEDALLION ARCHITECTURE FLOW                        ║
║                         (Camunda BPMN Process)                             ║
╚════════════════════════════════════════════════════════════════════════════╝

┌─────────────────────────────────────────────────────────────────────────────┐
│ STAGE 1: BRONZE LAYER - RAW DATA INGESTION (PARALLEL)                      │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  START ─────────→ PARALLEL GATEWAY ─────────→ ✓ 01. Ingest Customers       │
│                       ├──────────────────→ ✓ 02. Ingest Accounts           │
│                       ├──────────────────→ ✓ 03. Ingest Transactions       │
│                       ├──────────────────→ ✓ 04. Ingest Policies           │
│                       ├──────────────────→ ✓ 05. Ingest Claims             │
│                       ├──────────────────→ ✓ 06. Ingest Providers          │
│                       └──────────────────→ ✓ 07. Ingest Events             │
│                                                    │                        │
│                                                    ↓                        │
│                                         SYNC GATEWAY (Wait All)             │
│                                                    │                        │
│  Files Written:                                    │                        │
│  • bronze.raw_customers                            │                        │
│  • bronze.raw_accounts                             │                        │
│  • bronze.raw_transactions                         │                        │
│  • bronze.raw_policies                             │                        │
│  • bronze.raw_claims                               │                        │
│  • bronze.raw_providers                            │                        │
│  • bronze.raw_events                               │                        │
│                                                    ↓                        │
│  Quality Metrics:                                  │                        │
│  → records_ingested per entity                     │                        │
│  → load_timestamp tracked                          │                        │
│  → schema_validated                                │                        │
│                                                    ↓                        │
└─────────────────────────────────────────────────────────────────────────────┘


┌─────────────────────────────────────────────────────────────────────────────┐
│ STAGE 2: SILVER LAYER - TRANSFORMATION + VALIDATION + QUARANTINE (PARALLEL)│
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│                            PARALLEL GATEWAY ─────→ Transform Customers      │
│                                    ├──────────→ Transform Accounts          │
│                                    ├──────────→ Transform Transactions      │
│                                    ├──────────→ Transform Policies          │
│                                    ├──────────→ Transform Claims            │
│                                    ├──────────→ Transform Providers         │
│                                    └──────────→ Transform Events            │
│                                                    │                        │
│                                                    ↓                        │
│                                         SYNC GATEWAY (Wait All)             │
│                                                    │                        │
│  Valid Data Written:                               │                        │
│  • silver.customers (SCD Type 2)                   │                        │
│  • silver.accounts (Dedup + Validate)              │                        │
│  • silver.transactions (Coalesce + Partition)      │                        │
│  • silver.policies (Compute KPIs)                  │                        │
│  • silver.claims (JOIN Policies)                   │                        │
│  • silver.providers (Reference Table)              │                        │
│  • silver.events (APPEND-ONLY Log)                 │                        │
│                                                    │                        │
│  Quarantine Data (Invalid Records):                │                        │
│  • silver.QUARANTINE.customers                     │                        │
│  • silver.QUARANTINE.accounts                      │                        │
│  • silver.QUARANTINE.transactions                  │                        │
│  • silver.QUARANTINE.policies                      │                        │
│  • silver.QUARANTINE.claims                        │                        │
│  • silver.QUARANTINE.providers                     │                        │
│  • silver.QUARANTINE.events                        │                        │
│                                                    │                        │
│  Quality Metrics:                                  │                        │
│  → records_valid                                   │                        │
│  → records_quarantined                             │                        │
│  → quality_pass_rate_pct                           │                        │
│  → validation_breakdown                            │                        │
│  → quarantine_reason (audit trail)                 │                        │
│                                                    ↓                        │
└─────────────────────────────────────────────────────────────────────────────┘


┌─────────────────────────────────────────────────────────────────────────────┐
│ STAGE 3: GOLD LAYER - ANALYTICS & KPIs (PARALLEL)                          │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│                            PARALLEL GATEWAY ─────→ Customer 360 (25 KPIs)   │
│                                    ├──────────→ Account Health (15 KPIs)    │
│                                    ├──────────→ Policy Analytics (18 KPIs)  │
│                                    ├──────────→ Fraud Detection (16 KPIs)   │
│                                    ├──────────→ Claims Analysis (12 KPIs)   │
│                                    ├──────────→ Compliance (15 KPIs)        │
│                                    └──────────→ Segmentation (20 KPIs)      │
│                                                    │                        │
│                                                    ↓                        │
│                                         SYNC GATEWAY (Wait All)             │
│                                                    │                        │
│  Gold Layer Tables Created:                        │                        │
│  • gold.customer_360_master (25 KPIs)              │                        │
│  • gold.account_health_metrics (15 KPIs)           │                        │
│  • gold.policy_analytics (18 KPIs)                 │                        │
│  • gold.fraud_detection_scores (16 KPIs)           │                        │
│  • gold.claims_analysis (12 KPIs)                  │                        │
│  • gold.compliance_metrics (15 KPIs)               │                        │
│  • gold.customer_segments (20 KPIs)                │                        │
│                                                    │                        │
│  Total KPIs Generated: 111                         │                        │
│                                                    ↓                        │
└─────────────────────────────────────────────────────────────────────────────┘


┌─────────────────────────────────────────────────────────────────────────────┐
│ STAGE 4: FINAL TASKS - DASHBOARD & AUDIT                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│                                    ↓                                        │
│                         Generate Dashboard                                  │
│                         (Executive Summary)                                 │
│                                    │                                        │
│                                    ↓                                        │
│                         Audit Logging                                       │
│                         (Quality Metrics)                                   │
│                                    │                                        │
│                                    ↓                                        │
│                              END EVENT                                      │
│                         ✅ Pipeline Complete                                │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Task Topics & Execution

| Stage | Task Topic | Worker Function | Expected Duration |
|-------|-----------|-----------------|-------------------|
| **Bronze** | `bronze_ingest` | Read source → Add metadata → Write raw | 5-10 min |
| **Silver** | `silver_transform` | Validate → Quarantine → Transform → Write | 10-20 min |
| **Gold** | `gold_analytics` | Aggregate → Calculate KPIs → Write | 5-15 min |
| **Dashboard** | `dashboard` | Combine all analytics → Generate report | 2-5 min |
| **Audit** | `audit` | Log metrics → Quality check → Archive | 1-2 min |

---

## Parallel Execution Gains

```
SEQUENTIAL (Old):
Bronze Customers (10min) → 
Bronze Accounts (8min) → 
Bronze Transactions (12min) → 
Bronze Policies (6min) → 
Bronze Claims (7min) → 
Bronze Providers (5min) → 
Bronze Events (8min) = 56 minutes total

PARALLEL (New with Camunda):
All Bronze tasks run simultaneously = 12 minutes
All Silver tasks run simultaneously = 20 minutes
All Gold tasks run simultaneously = 15 minutes
= 47 minutes total

⏱️ SAVINGS: 9 minutes per run (16% improvement)
```

---

## Sample REST API Calls

### Start Process
```bash
curl -X POST \
  -H "Content-Type: application/json" \
  -d '{
    "businessKey": "daily-run-2026-07-18",
    "variables": {
      "environment": {"value": "production"},
      "notification_email": {"value": "team@bfsi.com"}
    }
  }' \
  http://localhost:8080/engine-rest/process-definition/key/medallion_architecture_flow/start
```

### Check Running Instances
```bash
curl http://localhost:8080/engine-rest/process-instance?processDefinitionKey=medallion_architecture_flow
```

### Get Task Details
```bash
curl http://localhost:8080/engine-rest/task?processDefinitionKey=medallion_architecture_flow
```

### View Historic Activity
```bash
curl http://localhost:8080/engine-rest/historic/activity-instance?processDefinitionKey=medallion_architecture_flow
```

---

## Quality Metrics Tracked

### Bronze Layer
- ✓ records_ingested
- ✓ records_read
- ✓ load_timestamp
- ✓ schema_validation_passed
- ✓ format_detected

### Silver Layer
- ✓ records_valid
- ✓ records_quarantined
- ✓ quality_pass_rate_pct
- ✓ validation_failures (by rule)
- ✓ quarantine_reason
- ✓ quarantine_timestamp
- ✓ quarantine_status

### Gold Layer
- ✓ kpis_generated
- ✓ datasets_created
- ✓ aggregations_complete
- ✓ dashboard_ready

---

## Error Handling

Each external task has:
- **Max Retries**: 2 (Bronze/Silver), 1 (Gold)
- **Retry Timeout**: 60 seconds (1 minute)
- **Incident Types**:
  - `BRONZE_INGEST_FAILED`
  - `SILVER_TRANSFORM_FAILED`
  - `GOLD_ANALYTICS_FAILED`

Failed tasks create **incidents** visible in Cockpit for manual review.

---

## Monitoring Dashboard (Cockpit)

Visit: `http://localhost:8080/camunda/app/cockpit/`

See:
- 🟢 Running instances (green = active)
- 🔴 Failed instances (red = error)
- ⏱️ Duration per task
- 📊 Success/failure rate
- 🔍 Activity logs
- 📋 Task assignments

---

## Performance Tuning

**Increase Parallelism:**
```xml
<property name="org.camunda.bpm.engine.rest.enableExpressiveHttpMatching">true</property>
```

**Increase Worker Threads:**
```python
executor = ExternalTaskExecutor(
    base_url=CAMUNDA_URL,
    max_tasks=10,  # Process 10 tasks in parallel
    poll_interval=1
)
```

**Increase Timeout:**
```python
task.complete(
    variables=result,
    lock_duration=60000  # 60 seconds
)
```

---

## Integration Points

- **Data Input**: Raw files → Bronze ingestion tasks
- **Data Output**: Gold tables → BI tools / Dashboards
- **Notification**: Task completion → Email alerts
- **Audit**: All activities → Compliance log
- **Monitoring**: Cockpit → Alert dashboard

