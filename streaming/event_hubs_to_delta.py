# Template only: requires the Spark Event Hubs connector, secret scope and
# durable checkpoint storage. This keeps the raw payload for replay/audit and
# adds a lightweight JSON parse status; business conformance happens in Silver.
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, StringType, StructField, StructType, TimestampType,
)

CATALOG, SCHEMA = "workspace", "automotive"
connection = dbutils.secrets.get(
    scope="YOUR_SECRET_SCOPE",
    key="event-hubs-connection-string",
)
eh_conf = {
    "eventhubs.connectionString":
        sc._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(connection)
}
events = spark.readStream.format("eventhubs").options(**eh_conf).load()

telemetry_schema = StructType([
    StructField("source_event_id", StringType()),
    StructField("plant_id", StringType()),
    StructField("machine_id", StringType()),
    StructField("event_ts", TimestampType()),
    StructField("metric_name", StringType()),
    StructField("metric_value", DoubleType()),
    StructField("unit", StringType()),
])

raw = (
    events.select(
        F.col("body").cast("string").alias("payload"),
        F.col("enqueuedTime").alias("enqueued_ts"),
        F.col("partition").alias("partition_id"),
        F.col("sequenceNumber").alias("sequence_number"),
        F.current_timestamp().alias("ingest_ts"),
    )
    .withColumn("parsed", F.from_json("payload", telemetry_schema))
    .withColumn("payload_valid", F.col("parsed").isNotNull())
    .select(
        "payload", "enqueued_ts", "partition_id", "sequence_number",
        "ingest_ts", "payload_valid", "parsed.*",
    )
)

(
    raw.writeStream
    .format("delta")
    .option(
        "checkpointLocation",
        "/Volumes/workspace/automotive/checkpoints/telemetry",
    )
    .outputMode("append")
    .toTable(f"{CATALOG}.{SCHEMA}.bronze_event_hubs_telemetry")
)
