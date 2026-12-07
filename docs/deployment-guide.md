# Deployment guide

1. Provision ADLS Gen2, ADF, Databricks and Event Hubs in an approved Azure environment.
2. Create a Unity Catalog schema and Volume; upload sample-data/.
3. Build and install the reusable PySpark package from the repository root with python -m pip install ., or build a wheel with python -m pip wheel --no-deps . and install that wheel as a Databricks library. Confirm the target Databricks Runtime's Spark/Python compatibility before installation.
4. Update catalog, schema, Volume and checkpoint paths in notebooks and streaming configuration.
5. Run notebooks in order and reconcile source, valid and quarantine counts. The Silver notebook is a full-snapshot pattern: it overwrites both curated and quarantine outputs to make reruns repeatable for a complete Bronze snapshot.
6. Configure the Spark Event Hubs connector, secret scope, consumer group and durable checkpoint path. Validate connector compatibility with the selected Databricks Runtime.
7. Create ADF linked services and datasets as described in adf/README.md, configure identity/networking and parameterise the pipeline JSON.
8. Test in a non-production environment before operational use.

Templates are not deployed Azure resources. Never commit credentials or secret values. The Event Hubs and ADF templates require environment-specific validation and are not covered by the Python unit-test workflow.
