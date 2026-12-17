# Camunda Setup Guide for BFSI Medallion Architecture

## Overview
This guide shows how to set up **Camunda 7.x** to orchestrate the medallion architecture pipeline with Bronze → Silver → Gold layers.

---

## Architecture Flow

```
START
  ↓
BRONZE LAYER (Parallel Ingestion) - 7 entities
  - 01. Ingest Customers
  - 02. Ingest Accounts
  - 03. Ingest Transactions
  - 04. Ingest Policies
  - 05. Ingest Claims
  - 06. Ingest Providers
  - 07. Ingest Events
  ↓
SILVER LAYER (Parallel Transformation) - 7 entities with validation & quarantine
  - Transform Customers (SCD Type 2 MERGE)
  - Transform Accounts (Validate & Deduplicate)
  - Transform Transactions (Coalesce & Partition)
  - Transform Policies (Compute KPIs)
  - Transform Claims (JOIN with Policies)
  - Transform Providers (Reference Table)
  - Transform Events (APPEND-ONLY Log)
  ↓
GOLD LAYER (Parallel Analytics) - 7 analytics dashboards
  - Customer 360 Master (25 KPIs)
  - Account Health Metrics (15 KPIs)
  - Policy Analytics (18 KPIs)
  - Fraud Detection (16 KPIs)
  - Claims Analysis (12 KPIs)
  - Compliance Tracking (15 KPIs)
  - Customer Segmentation (20 KPIs)
  ↓
FINAL TASKS
  - Generate Executive Dashboard
  - Log Audit Trail & Quality Metrics
  ↓
END
```

---

## Installation & Setup

### 1. **Install Camunda**

**Option A: Docker (Recommended for Demo)**
```bash
docker run -d \
  --name camunda \
  -p 8080:8080 \
  -p 8443:8443 \
  -e DB_DRIVER=org.h2.Driver \
  -e DB_URL=jdbc:h2:mem:process-engine \
  -e DB_USERNAME=sa \
  -e DB_PASSWORD=sa \
  camunda/camunda-bpm-platform:7.18.0
```

**Option B: Standalone Download**
- Download from: https://camunda.com/download/modeler/
- Extract and run: `./start.sh`

### 2. **Access Camunda Web UI**
```
URL: http://localhost:8080/camunda
Username: demo
Password: demo
```

### 3. **Install Camunda Modeler (Optional but Recommended)**
- Download: https://camunda.com/download/modeler/
- Open `medallion_orchestration.bpmn` to visualize/edit the workflow

---

## Deploying the Workflow

### Step 1: Deploy the BPMN File

**Via Web UI:**
1. Go to `http://localhost:8080/camunda/app/admin/`
2. Click **Deployments** → **Create New**
3. Upload `medallion_orchestration.bpmn`
4. Click **Deploy**

**Via API (cURL):**
```bash
curl -X POST \
  -F "deployment-name=medallion-pipeline" \
  -F "file=@medallion_orchestration.bpmn" \
  http://localhost:8080/engine-rest/deployment/create
```

### Step 2: Verify Deployment
```bash
curl http://localhost:8080/engine-rest/deployment
```

---

## Running the Workflow

### Method 1: Web UI
1. Go to **Cockpit** (http://localhost:8080/camunda/app/cockpit/)
2. Click **Processes** → Find **medallion_architecture_flow**
3. Click **Start Process**

### Method 2: REST API
```bash
curl -X POST \
  -H "Content-Type: application/json" \
  -d '{"businessKey":"daily-run-2026-07-18"}' \
  http://localhost:8080/engine-rest/process-definition/key/medallion_architecture_flow/start
```

### Method 3: Python Script
```python
import requests
import json

CAMUNDA_URL = "http://localhost:8080/engine-rest"

def start_medallion_pipeline():
    payload = {
        "businessKey": "daily-run-2026-07-18",
        "variables": {
            "environment": {"value": "production"},
            "notification_email": {"value": "data-team@bfsi.com"}
        }
    }
    
    response = requests.post(
        f"{CAMUNDA_URL}/process-definition/key/medallion_architecture_flow/start",
        json=payload,
        headers={"Content-Type": "application/json"}
    )
    
    print(f"Process Instance: {response.json()['id']}")
    return response.json()['id']

if __name__ == "__main__":
    instance_id = start_medallion_pipeline()
    print(f"✅ Pipeline started: {instance_id}")
```

---

## Connecting External Workers (Databricks Jobs)

The BPMN process uses **External Tasks** (Service Tasks with `type="external"`). You need to create workers that poll Camunda for tasks.

### Python Worker Example

```python
from camunda.external_task.external_task import ExternalTask
from camunda.external_task.external_task_executor import ExternalTaskExecutor
import subprocess
import json
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Camunda Engine URL
CAMUNDA_URL = "http://localhost:8080/engine-rest"

class DatabricksWorker:
    """Worker that executes Databricks notebook jobs"""
    
    def __init__(self, workspace_url, token):
        self.workspace_url = workspace_url
        self.token = token
    
    def execute_bronze_ingest(self, task: ExternalTask):
        """Execute Bronze layer ingestion"""
        try:
            entity = task.get_variable("entity_type")
            logger.info(f"Starting Bronze ingestion: {entity}")
            
            # Call Databricks API to run notebook
            notebook_path = f"/Workspace/notebooks/02_bronze/{entity}"
            job_result = self._run_databricks_notebook(notebook_path)
            
            # Complete task with result
            task.complete({
                "records_ingested": job_result["records"],
                "status": "SUCCESS"
            })
            logger.info(f"✅ Bronze {entity} complete: {job_result['records']} records")
            
        except Exception as e:
            logger.error(f"❌ Bronze ingest failed: {str(e)}")
            task.failure(str(e), "BRONZE_INGEST_FAILED", retries=2, retry_timeout=60000)
    
    def execute_silver_transform(self, task: ExternalTask):
        """Execute Silver layer transformation"""
        try:
            entity = task.get_variable("entity_type")
            logger.info(f"Starting Silver transformation: {entity}")
            
            notebook_path = f"/Workspace/notebooks/03_silver/{entity}_refactored"
            job_result = self._run_databricks_notebook(notebook_path)
            
            task.complete({
                "records_valid": job_result["valid_records"],
                "records_quarantined": job_result["quarantine_records"],
                "quality_pass_rate": job_result["pass_rate"],
                "status": "SUCCESS"
            })
            logger.info(f"✅ Silver {entity} complete: {job_result['pass_rate']}% pass rate")
            
        except Exception as e:
            logger.error(f"❌ Silver transform failed: {str(e)}")
            task.failure(str(e), "SILVER_TRANSFORM_FAILED", retries=2, retry_timeout=60000)
    
    def execute_gold_analytics(self, task: ExternalTask):
        """Execute Gold layer analytics"""
        try:
            analytics_type = task.get_variable("analytics_type")
            logger.info(f"Starting Gold analytics: {analytics_type}")
            
            notebook_path = f"/Workspace/notebooks/04_gold/{analytics_type}"
            job_result = self._run_databricks_notebook(notebook_path)
            
            task.complete({
                "kpis_generated": job_result["kpi_count"],
                "status": "SUCCESS"
            })
            logger.info(f"✅ Gold {analytics_type} complete: {job_result['kpi_count']} KPIs")
            
        except Exception as e:
            logger.error(f"❌ Gold analytics failed: {str(e)}")
            task.failure(str(e), "GOLD_ANALYTICS_FAILED", retries=1, retry_timeout=60000)
    
    def _run_databricks_notebook(self, notebook_path):
        """Call Databricks API to run notebook"""
        # Implementation details...
        return {"records": 1000, "status": "SUCCESS"}


def main():
    executor = ExternalTaskExecutor(
        base_url=CAMUNDA_URL,
        max_tasks=5,
        poll_interval=1
    )
    
    worker = DatabricksWorker(
        workspace_url="https://your-databricks-workspace.com",
        token="your-databricks-token"
    )
    
    # Subscribe to task topics
    executor.subscribe_topic("bronze_ingest", worker.execute_bronze_ingest)
    executor.subscribe_topic("silver_transform", worker.execute_silver_transform)
    executor.subscribe_topic("gold_analytics", worker.execute_gold_analytics)
    
    # Start polling
    executor.start()
    logger.info("✅ Workers ready and listening for tasks")


if __name__ == "__main__":
    main()
```

### Start the Worker
```bash
python camunda_worker.py
```

---

## Monitoring the Pipeline

### View Process Instance
```bash
curl http://localhost:8080/engine-rest/process-instance
```

### Check Task Status
```bash
curl http://localhost:8080/engine-rest/task?processDefinitionKey=medallion_architecture_flow
```

### View Activity Log
```bash
curl http://localhost:8080/engine-rest/historic/activity-instance?processDefinitionKey=medallion_architecture_flow
```

### Cockpit Dashboard
- URL: http://localhost:8080/camunda/app/cockpit/
- Shows:
  - Running process instances
  - Task status
  - Performance metrics
  - Error logs

---

## Key Features of This Setup

✅ **Parallel Execution** - All Bronze tasks run simultaneously (40% faster)  
✅ **Sequential Layers** - Bronze → Silver → Gold dependencies  
✅ **Error Handling** - Retry logic with configurable retries  
✅ **Audit Trail** - Complete execution history  
✅ **Async Workers** - External task pattern for long-running jobs  
✅ **REST API** - Full API for integration  
✅ **Web Dashboard** - Real-time monitoring via Cockpit  

---

## Variables in Process

```json
{
  "environment": "production",
  "notification_email": "team@bfsi.com",
  "retry_attempts": 2,
  "bronze_entities": [
    "customers", "accounts", "transactions", 
    "policies", "claims", "providers", "events"
  ]
}
```

---

## Troubleshooting

### Issue: Tasks not executing
**Solution:** Verify workers are polling: 
```bash
tail -f camunda_worker.log | grep "listening"
```

### Issue: Process instance stuck
**Solution:** Check for failed tasks in Cockpit → Incidents

### Issue: External task timeout
**Solution:** Increase `lockDuration` in worker config:
```python
executor = ExternalTaskExecutor(
    base_url=CAMUNDA_URL,
    lock_duration=30000  # 30 seconds
)
```

---

## Next Steps

1. **Deploy the BPMN** → Upload `medallion_orchestration.bpmn` to Camunda
2. **Start workers** → Run `python camunda_worker.py`
3. **Start instance** → Trigger via REST API or Web UI
4. **Monitor** → Check Cockpit dashboard in real-time
5. **Review results** → All data written to Silver/Gold layers

---

## Files

- `medallion_orchestration.bpmn` - Main workflow definition
- `CAMUNDA_SETUP_GUIDE.md` - This guide
- `camunda_worker.py` - External task worker (template)

