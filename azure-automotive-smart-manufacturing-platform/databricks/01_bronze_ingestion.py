from pyspark.sql import functions as F
CATALOG, SCHEMA, VOLUME = "workspace", "automotive", "landing"
BASE = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
for name, source in [("machine_telemetry","synthetic_gateway"),("production_orders","synthetic_mes")]:
    df = spark.read.option("header", True).csv(f"{BASE}/{name}.csv").withColumn("ingest_ts", F.current_timestamp()).withColumn("source_system", F.lit(source))
    df.write.format("delta").mode("append").saveAsTable(f"{CATALOG}.{SCHEMA}.bronze_{name}")
