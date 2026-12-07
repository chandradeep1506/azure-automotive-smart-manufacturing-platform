# Architecture decisions

1. Medallion lakehouse: preserve source evidence in Bronze, conform in Silver and publish business products in Gold.
2. Separate batch and streaming: ADF for scheduled extracts; Event Hubs for telemetry. Shared metadata and monitoring are essential.
3. Retain event and ingestion timestamps for event-time windows and latency measurement.
4. Quarantine invalid records with reason codes for stewardship and reprocessing.
5. Analytics is read-only; no machine actuation or safety-control functionality.
