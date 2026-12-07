# Template only: configure Event Hubs, secret scope and durable checkpoint.
from pyspark.sql import functions as F
connection = dbutils.secrets.get(scope="YOUR_SECRET_SCOPE", key="event-hubs-connection-string")
eh_conf = {"eventhubs.connectionString": sc._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(connection)}
events = spark.readStream.format("eventhubs").options(**eh_conf).load()
parsed = events.select(F.col("body").cast("string").alias("payload"), F.col("enqueuedTime").alias("enqueued_ts")).withColumn("ingest_ts", F.current_timestamp())
(parsed.writeStream.format("delta").option("checkpointLocation","/Volumes/workspace/automotive/checkpoints/telemetry").outputMode("append").toTable("workspace.automotive.bronze_event_hubs_payload"))
