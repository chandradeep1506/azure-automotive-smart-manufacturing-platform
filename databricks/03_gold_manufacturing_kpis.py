from pyspark.sql import functions as F
CATALOG, SCHEMA = "workspace", "automotive"
df = spark.table(f"{CATALOG}.{SCHEMA}.silver_machine_telemetry")
hourly = (df.withColumn("event_hour", F.date_trunc("hour", "event_ts"))
    .groupBy("plant_id","machine_id","metric_name","unit","event_hour")
    .agg(F.avg("metric_value").alias("avg_metric_value"), F.max("metric_value").alias("max_metric_value"), F.count("*").alias("sample_count")))
hourly.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.gold_machine_hourly_metrics")
