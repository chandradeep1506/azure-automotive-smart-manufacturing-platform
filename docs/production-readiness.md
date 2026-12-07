# Production readiness checklist

This repository is an independent reference implementation using synthetic data. Passing its unit tests does not establish production readiness or prove that Azure services have been deployed.

## Data and contracts
- [ ] Confirm source ownership, data contracts, schema evolution and event identity with ERP/MES/QMS/OT teams.
- [ ] Define event-time vs ingestion-time semantics, late-arrival windows and replay retention.
- [ ] Validate telemetry ranges and metric/unit mappings with equipment vendors and plant engineers.
- [ ] Agree KPI calendars, exclusions, rework treatment and ideal cycle standards with business owners.
- [ ] Define retention, deletion, lineage and audit requirements.

## Reliability and processing
- [ ] Use deterministic event deduplication and document the tie-breaker.
- [ ] Make batch outputs idempotent; choose snapshot overwrite or incremental Delta MERGE deliberately.
- [ ] Monitor quarantine volume and prevent silent loss of malformed events.
- [ ] Configure Event Hubs consumer groups, partition strategy, checkpoint durability, replay and dead-letter handling.
- [ ] Test late events, duplicate events, schema changes, empty batches and restart recovery.
- [ ] Define backfill, reprocessing and reconciliation procedures.

## Security and OT/IT boundary
- [ ] Use managed identities where supported, least-privilege RBAC and Key Vault-backed secrets.
- [ ] Review network segmentation, private endpoints, egress and OT/IT security controls.
- [ ] Keep analytics isolated from machine-control and safety systems.
- [ ] Classify supplier, vehicle and operational data; apply approved retention and access policies.

## Operations
- [ ] Define freshness, completeness, availability and processing-latency SLIs/SLOs.
- [ ] Alert on pipeline failures, lag, checkpoint errors, quarantine spikes and unexpected volume changes.
- [ ] Test regional recovery, restore procedures, capacity and cost under realistic load.
- [ ] Establish ownership, on-call runbooks, release approvals and rollback procedures.

## Evidence status
- [x] Repository unit tests execute in GitHub Actions (see the workflow badge and Actions history).
- [ ] Full Databricks notebook execution in a target workspace.
- [ ] Azure Data Factory import and integration test.
- [ ] Event Hubs end-to-end streaming and replay test.
- [ ] Security, performance, DR and operational acceptance.
