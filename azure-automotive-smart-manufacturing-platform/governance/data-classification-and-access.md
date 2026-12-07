# Data classification and access

| Data | Suggested classification | Controls |
|---|---|---|
| Supplier pricing/contracts | Confidential | Procurement role access, masking |
| Vehicle/build identifiers | Commercially sensitive | Tokenise where possible; restrict raw access |
| Machine telemetry | Internal operational | Plant/site scopes, retention, OT security review |
| Quality inspections | Internal/confidential | Role-based access and audit |
| Aggregated plant KPIs | Internal | Certified semantic models and row-level access |

Use managed identities, Key Vault, Unity Catalog grants, role separation, lineage and audit. Do not connect analytics compute to machine-control networks without formal OT security approval.
