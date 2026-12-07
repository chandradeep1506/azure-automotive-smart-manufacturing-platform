from pyspark.sql import functions as F
from automotive_platform.telemetry import machine_hourly_metrics
from automotive_platform.kpis import production_attainment, first_pass_yield

CATALOG, SCHEMA = "workspace", "automotive"

def publish(df, table_name):
    (
        df.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{CATALOG}.{SCHEMA}.{table_name}")
    )

# Machine telemetry: hourly aggregates by plant, machine, metric and unit.
telemetry = spark.table(f"{CATALOG}.{SCHEMA}.silver_machine_telemetry")
publish(machine_hourly_metrics(telemetry), "gold_machine_hourly_metrics")

# Production plan attainment.
production = spark.table(f"{CATALOG}.{SCHEMA}.silver_production_orders")
publish(production_attainment(production), "gold_production_attainment")

# First-pass yield. Unknown outcomes are quarantined in Silver and excluded.
quality = spark.table(f"{CATALOG}.{SCHEMA}.silver_quality_inspections")
publish(first_pass_yield(quality), "gold_first_pass_yield")

# Supplier receipt and dispatch operational summaries.
supplier = spark.table(f"{CATALOG}.{SCHEMA}.silver_supplier_receipts")
supplier_kpi = (
    supplier.groupBy("supplier_id", "component_id")
    .agg(
        F.sum("received_qty").alias("total_received_qty"),
        F.countDistinct("receipt_id").alias("receipt_count"),
    )
)
publish(supplier_kpi, "gold_supplier_receipts")

dispatch = spark.table(f"{CATALOG}.{SCHEMA}.silver_dispatch")
dispatch_kpi = (
    dispatch.groupBy("destination", "status")
    .agg(F.countDistinct("dispatch_id").alias("dispatch_count"))
)
publish(dispatch_kpi, "gold_dispatch_status")

print("Gold data products completed")
for table in [
    "gold_machine_hourly_metrics", "gold_production_attainment",
    "gold_first_pass_yield", "gold_supplier_receipts", "gold_dispatch_status",
]:
    print(f"{table}: {spark.table(f'{CATALOG}.{SCHEMA}.{table}').count()} rows")
