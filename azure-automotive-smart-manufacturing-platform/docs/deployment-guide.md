# Deployment guide

1. Provision ADLS Gen2, ADF, Databricks and Event Hubs in an approved Azure environment.
2. Create a Unity Catalog schema and Volume; upload `sample-data/`.
3. Upload/package `src/automotive_platform`; update catalog and Volume paths in notebooks.
4. Run notebooks in order and reconcile source, valid and quarantine counts.
5. Configure Event Hubs secret scope, consumer group and durable checkpoint path.
6. Create ADF linked services/datasets, configure identity/networking and parameterise the pipeline JSON.
7. Test in a non-production environment before operational use.

Templates are not deployed Azure resources. Never commit credentials or secret values.
