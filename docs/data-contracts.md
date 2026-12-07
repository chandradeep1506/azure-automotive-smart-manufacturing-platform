# Illustrative data contracts

| Entity | Candidate key | Important fields |
|---|---|---|
| Supplier receipt | receipt_id + line_id | supplier_id, component_id, lot_id, received_qty, receipt_ts |
| Production order | production_order_id | model_code, planned_qty, start_ts, plant_id |
| Vehicle build | vin_token | production_order_id, model_code, build_ts, line_id |
| Machine telemetry | source_event_id | machine_id, event_ts, ingest_ts, metric_name, metric_value, unit |
| Quality inspection | inspection_id | vin_token, station_id, defect_code, severity, disposition |
| Dispatch | dispatch_id + line_id | vin_token, destination, dispatch_ts, status |

Simplified examples only. Define timezone, units, enumerations, key uniqueness, privacy classification and schema-change policy with source owners.
