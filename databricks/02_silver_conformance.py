# Batch snapshot pattern: rerunning this notebook replaces both outputs, so
# quarantine does not accumulate duplicate rejects on a retry.
from pyspark.sql import functions as F
from automotive_platform.quality import validate_telemetry, deduplicate_telemetry

CATALOG, SCHEMA = "workspace", "automotive"
raw = spark.table(f"{CATALOG}.{SCHEMA}.bronze_machine_telemetry")

valid, quarantine = validate_telemetry(raw)
deduplicated = deduplicate_telemetry(valid)

(
    deduplicated.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.silver_machine_telemetry")
)
(
    quarantine.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.quarantine_machine_telemetry")
)
