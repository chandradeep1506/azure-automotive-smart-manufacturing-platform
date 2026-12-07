from pyspark.sql import functions as F
from automotive_platform.telemetry import machine_hourly_metrics
from automotive_platform.kpis import production_attainment, first_pass_yield, overall_equipment_effectiveness

CATALOG, SCHEMA = "workspace", "automotive"

telemetry = spark.table(f"{CATALOG}.{SCHEMA}.silver_machine_telemetry")
hourly = machine_hourly_metrics(telemetry)
(
    hourly.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.gold_machine_hourly_metrics")
)

# The following tables are optional until corresponding source tables are populated.
if spark.catalog.tableExists(f"{CATALOG}.{SCHEMA}.silver_production_orders"):
    production = production_attainment(spark.table(f"{CATALOG}.{SCHEMA}.silver_production_orders"))
    production.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{CATALOG}.{SCHEMA}.gold_production_attainment"
    )

if spark.catalog.tableExists(f"{CATALOG}.{SCHEMA}.silver_quality_inspections"):
    quality = first_pass_yield(spark.table(f"{CATALOG}.{SCHEMA}.silver_quality_inspections"))
    quality.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{CATALOG}.{SCHEMA}.gold_first_pass_yield"
    )

if spark.catalog.tableExists(f"{CATALOG}.{SCHEMA}.silver_oee_inputs"):
    oee = overall_equipment_effectiveness(spark.table(f"{CATALOG}.{SCHEMA}.silver_oee_inputs"))
    oee.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{CATALOG}.{SCHEMA}.gold_oee"
    )
