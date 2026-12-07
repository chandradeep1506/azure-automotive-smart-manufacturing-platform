# Azure Data Factory template notes

The pipeline JSON is an importable starting template, not a complete factory deployment.

## Required objects

Create these linked services in your ADF instance and replace placeholder names with your approved integration/runtime configuration:

- ls_adls_gen2_automotive — ADLS Gen2 landing storage, preferably using managed identity.
- ls_source_automotive — source connection for the production-order extract (or replace with the actual ERP/MES source).

Create these datasets:

- ds_automotive_source_csv — source CSV dataset. Parameterise the source folder/file path for the production-order extract.
- ds_automotive_landing_csv — ADLS Gen2 delimited-text dataset. Parameterise the landing folder and file name.

## Before importing/running

1. Confirm the source file format, encoding, delimiter, header and schema.
2. Configure managed identity permissions and private networking.
3. Add pipeline parameters for environment, plant and source batch where appropriate.
4. Add failure handling, retry policy, logging and alert routing.
5. Add a batch manifest/control table and reconcile source vs landed row counts.
6. Add separate activities/datasets for supplier receipts, quality inspections and dispatch when those domains are onboarded.

The checked-in JSON currently demonstrates one production-order copy activity only. It does not claim to implement every source domain or a complete enterprise ingestion framework.
