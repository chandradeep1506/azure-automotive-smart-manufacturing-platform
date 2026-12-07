# Azure Automotive Smart Manufacturing Data Platform

[![Python tests](https://github.com/REPLACE_OWNER/azure-automotive-smart-manufacturing-platform/actions/workflows/tests.yml/badge.svg)](https://github.com/REPLACE_OWNER/azure-automotive-smart-manufacturing-platform/actions/workflows/tests.yml)

Independent portfolio reference architecture integrating automotive supplier, production, industrial IoT, quality and finished-vehicle delivery data using Azure, Databricks, PySpark and Delta Lake.

> **Scope:** Synthetic data only. Not connected to an OEM or factory; does not control machinery; not a production deployment. Azure assets are templates requiring configuration and validation.

## Business outcomes
- Trace components from supplier receipt into vehicle assembly.
- Combine ERP/MES/QMS batch data with near-real-time machine telemetry.
- Detect duplicate, malformed, missing and late-arriving records.
- Track production output, downtime, defects and rework.
- Publish supplier, production, equipment-health, quality and dispatch analytics.

## Architecture

```mermaid
flowchart LR
  ERP[ERP / Supplier] --> ADF[Azure Data Factory]
  MES[MES / Production] --> ADF
  QMS[QMS / Quality] --> ADF
  WMS[Warehouse / Dispatch] --> ADF
  PLC[Machine sensors] --> EH[Event Hubs]
  ADF --> LAND[ADLS Gen2 Landing]
  LAND --> BR[Bronze Delta]
  EH --> BR
  BR --> SI[Silver validation and conformance]
  SI --> GO[Gold manufacturing data products]
  GO --> FAB[Fabric / Power BI]
  SI --> API[Optional operational serving]
  UC[Unity Catalog / RBAC / Key Vault] -.-> BR
  UC -.-> SI
  UC -.-> GO
```

## Domains and data products

| Domain | Example data | Curated output |
|---|---|---|
| Supplier | Purchase orders, component lots, receipts | Supplier delivery and quality scorecard |
| Production | Orders, vehicle builds, stations, shifts | Hourly production and plan-vs-actual |
| Industrial IoT | Machine, event time, temperature, vibration, status | Equipment health and downtime |
| Quality | Inspection, defect, severity, rework | First-pass yield and defect trends |
| Delivery | Finished vehicle, inventory, dispatch | Finished-goods and delivery readiness |

## Medallion layers
- **Landing:** source files and captured events.
- **Bronze:** source-faithful records plus source, ingestion timestamp and event/batch identifiers.
- **Silver:** typed, validated, deduplicated and conformed entities; invalid records quarantined with reason codes.
- **Gold:** production KPIs, supplier performance, quality trends, equipment health and dispatch readiness.

## Repository structure
```text
.github/workflows/       CI tests
adf/pipelines/            ADF batch template
architecture/             Overview, decisions, diagrams
databricks/                Bronze, Silver and Gold examples
docs/                      Deployment, contracts, KPI and readiness guides
governance/                Classification and access
monitoring/                Operational metrics
sample-data/               Synthetic CSV datasets
src/automotive_platform/   Reusable PySpark logic
streaming/                 Event Hubs ingestion template
tests/                     Unit tests
```

## Run tests locally
Python 3.10+ and Java compatible with PySpark are required.
```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements-test.txt
$env:PYTHONPATH="src"
python -m pytest -q
```

## Databricks and Azure setup
1. Create a Unity Catalog schema and Volume for sample files.
2. Upload `sample-data/` and `src/automotive_platform`.
3. Update catalog and Volume paths in notebooks.
4. Run notebooks in numerical order.
5. Configure Event Hubs secrets and checkpoint storage before streaming.
6. Create ADF linked services and datasets before importing its template.

See [deployment guide](docs/deployment-guide.md). Databricks Free Edition supports selected Serverless Spark logic, but the full pattern requires separately provisioned Azure services.

## Engineering principles
Assume at-least-once delivery; retain event and ingestion timestamps; deduplicate only with stable event identifiers; define late-arrival and watermark policies; keep machine safety/control outside analytics; validate OEE and quality definitions with domain owners; use least privilege, managed identities, Key Vault, lineage and audit.

## Limitations
No live MES/ERP connector, OEM protocol integration, machine-control functionality, validated predictive-maintenance model, production SLA, security certification or live Azure deployment is included. KPI definitions and sample data are illustrative. Production use requires plant-specific modelling, OT/IT security review, load testing, DR and operational sign-off.

## License
MIT.
