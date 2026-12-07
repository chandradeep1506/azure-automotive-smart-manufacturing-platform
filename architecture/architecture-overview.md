# Architecture overview

Integrates ERP, MES, QMS, warehouse/dispatch and industrial telemetry.

- Batch: ERP/MES/QMS/WMS -> ADF -> ADLS Gen2 landing -> Bronze -> Silver -> Gold.
- Streaming: machine gateway -> Event Hubs -> Structured Streaming -> Bronze -> Silver telemetry aggregates/downtime -> Gold.
- Serving: Fabric semantic models and reports; optional operational API/Cosmos DB projection.
- Governance: Unity Catalog, managed identities, Key Vault, RBAC, audit, lineage and monitoring.

Traceability links supplier component lot -> goods receipt -> production order -> vehicle build -> quality inspection -> finished vehicle dispatch. Confirm keys and cardinalities with source owners.

Design for replay, event-time processing, late data, schema evolution, quarantine, plant-level access, privacy, recovery, backfill and telemetry cost.
