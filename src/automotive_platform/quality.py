from pyspark.sql import functions as F

def validate_telemetry(df):
    required = ["source_event_id", "machine_id", "event_ts", "metric_name", "metric_value", "unit"]
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")
    typed = df.withColumn("event_ts", F.to_timestamp("event_ts")).withColumn("metric_value", F.col("metric_value").cast("double"))
    reason = (F.when(F.col("source_event_id").isNull(), "MISSING_EVENT_ID")
        .when(F.col("machine_id").isNull(), "MISSING_MACHINE_ID")
        .when(F.col("event_ts").isNull(), "INVALID_EVENT_TIMESTAMP")
        .when(F.col("metric_name").isNull(), "MISSING_METRIC_NAME")
        .when(F.col("metric_value").isNull(), "INVALID_METRIC_VALUE")
        .when(F.col("unit").isNull(), "MISSING_UNIT"))
    checked = typed.withColumn("rejection_reason", reason)
    return checked.filter(F.col("rejection_reason").isNull()).drop("rejection_reason"), checked.filter(F.col("rejection_reason").isNotNull())

def deduplicate_telemetry(df):
    return df.dropDuplicates(["source_event_id"])
