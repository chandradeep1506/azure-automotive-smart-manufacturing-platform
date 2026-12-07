from pyspark.sql import Window
from pyspark.sql import functions as F


def validate_telemetry(df):
    """Split telemetry into valid and quarantined rows with actionable reason codes."""
    required = [
        "source_event_id", "machine_id", "event_ts",
        "metric_name", "metric_value", "unit",
    ]
    missing = [column for column in required if column not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    typed = (
        df.withColumn("source_event_id", F.trim(F.col("source_event_id").cast("string")))
        .withColumn("machine_id", F.trim(F.col("machine_id").cast("string")))
        .withColumn("metric_name", F.trim(F.col("metric_name").cast("string")))
        .withColumn("unit", F.trim(F.col("unit").cast("string")))
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn("metric_value", F.col("metric_value").cast("double"))
    )

    value = F.col("metric_value")
    invalid_number = (
        value.isNull()
        | F.isnan(value)
        | (F.abs(value) == F.lit(float("inf")))
    )
    reason = (
        F.when(F.col("source_event_id").isNull() | (F.col("source_event_id") == ""), "MISSING_EVENT_ID")
        .when(F.col("machine_id").isNull() | (F.col("machine_id") == ""), "MISSING_MACHINE_ID")
        .when(F.col("event_ts").isNull(), "INVALID_EVENT_TIMESTAMP")
        .when(F.col("metric_name").isNull() | (F.col("metric_name") == ""), "MISSING_METRIC_NAME")
        .when(invalid_number, "INVALID_METRIC_VALUE")
        .when(F.col("unit").isNull() | (F.col("unit") == ""), "MISSING_UNIT")
    )

    checked = typed.withColumn("rejection_reason", reason)
    valid = checked.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")
    quarantine = checked.filter(F.col("rejection_reason").isNotNull())
    return valid, quarantine


def deduplicate_telemetry(df, key="source_event_id"):
    """Keep one deterministic row per event, preferring the newest available metadata.

    Preferred ordering: event_version, ingest_ts, event_ts (descending).
    A canonical row hash provides a deterministic final tie-breaker when the
    preferred fields are absent or equal. Rows without an event key are retained
    for the validation/quarantine stage rather than collapsed together.
    """
    if key not in df.columns:
        raise ValueError(f"Deduplication key '{key}' is missing")

    preferred = [
        F.col(column).desc_nulls_last()
        for column in ("event_version", "ingest_ts", "event_ts")
        if column in df.columns
    ]
    canonical_columns = sorted(df.columns)
    canonical_json = F.to_json(F.struct(*[F.col(c) for c in canonical_columns]))
    tie_breaker = F.sha2(canonical_json, 256).desc()

    keyed = df.filter(F.col(key).isNotNull())
    unkeyed = df.filter(F.col(key).isNull())
    window = Window.partitionBy(key).orderBy(*(preferred + [tie_breaker]))
    winners = keyed.withColumn("_event_rank", F.row_number().over(window)).filter(
        F.col("_event_rank") == 1
    ).drop("_event_rank")
    return winners.unionByName(unkeyed)
