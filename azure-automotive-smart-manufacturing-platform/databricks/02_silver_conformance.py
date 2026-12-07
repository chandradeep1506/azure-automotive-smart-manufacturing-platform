from pyspark.sql import functions as F
CATALOG, SCHEMA = "workspace", "automotive"
raw = spark.table(f"{CATALOG}.{SCHEMA}.bronze_machine_telemetry")
typed = raw.withColumn("event_ts", F.to_timestamp("event_ts")).withColumn("metric_value", F.col("metric_value").cast("double"))
bad = typed.filter(F.col("source_event_id").isNull() | F.col("machine_id").isNull() | F.col("event_ts").isNull() | F.col("metric_value").isNull())
good = typed.filter(F.col("source_event_id").isNotNull() & F.col("machine_id").isNotNull() & F.col("event_ts").isNotNull() & F.col("metric_value").isNotNull()).dropDuplicates(["source_event_id"])
good.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.silver_machine_telemetry")
bad.withColumn("rejection_reason", F.lit("REQUIRED_FIELD_OR_CAST_FAILURE")).write.format("delta").mode("append").saveAsTable(f"{CATALOG}.{SCHEMA}.quarantine_machine_telemetry")
