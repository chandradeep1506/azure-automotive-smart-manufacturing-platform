from pyspark.sql import functions as F

def machine_hourly_metrics(df):
    return (df.withColumn("event_hour", F.date_trunc("hour", F.col("event_ts")))
        .groupBy("plant_id", "machine_id", "metric_name", "unit", "event_hour")
        .agg(F.avg("metric_value").alias("avg_metric_value"), F.max("metric_value").alias("max_metric_value"), F.count("*").alias("sample_count")))
