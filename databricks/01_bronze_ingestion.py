# Re-runnable full-snapshot ingestion for the synthetic portfolio datasets.
from pyspark.sql import functions as F

CATALOG, SCHEMA, VOLUME = "workspace", "automotive", "landing"
BASE = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

sources = {
    "machine_telemetry": "synthetic_gateway",
    "production_orders": "synthetic_mes",
    "quality_inspections": "synthetic_qms",
    "supplier_receipts": "synthetic_supplier",
    "dispatch": "synthetic_logistics",
}

for name, source in sources.items():
    df = (
        spark.read.option("header", True).option("inferSchema", False)
        .csv(f"{BASE}/{name}.csv")
        .withColumn("ingest_ts", F.current_timestamp())
        .withColumn("source_system", F.lit(source))
        .withColumn("source_file", F.lit(f"{name}.csv"))
    )
    (
        df.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{CATALOG}.{SCHEMA}.bronze_{name}")
    )

print("Bronze snapshot ingestion completed")
for name in sources:
    table = f"{CATALOG}.{SCHEMA}.bronze_{name}"
    print(f"{table}: {spark.table(table).count()} rows")
