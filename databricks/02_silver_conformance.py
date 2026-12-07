# Full-snapshot conformance: rerunning replaces curated and quarantine outputs.
from pyspark.sql import functions as F
from automotive_platform.quality import validate_telemetry, deduplicate_telemetry

CATALOG, SCHEMA = "workspace", "automotive"

def replace_table(df, table_name):
    (
        df.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{CATALOG}.{SCHEMA}.{table_name}")
    )

# 1. Industrial IoT telemetry: type, validate, quarantine and deduplicate.
raw_telemetry = spark.table(f"{CATALOG}.{SCHEMA}.bronze_machine_telemetry")
valid_telemetry, quarantine_telemetry = validate_telemetry(raw_telemetry)
silver_telemetry = deduplicate_telemetry(valid_telemetry)
replace_table(silver_telemetry, "silver_machine_telemetry")
replace_table(quarantine_telemetry, "quarantine_machine_telemetry")

# 2. Production orders: enforce numeric/date types and quarantine invalid records.
raw_production = spark.table(f"{CATALOG}.{SCHEMA}.bronze_production_orders")
production_typed = (
    raw_production
    .withColumn("planned_units", F.col("planned_units").cast("long"))
    .withColumn("good_units", F.col("good_units").cast("long"))
    .withColumn("production_date", F.to_date("production_date"))
)
production_reason = (
    F.when(F.col("production_order_id").isNull() | (F.trim("production_order_id") == ""), "MISSING_ORDER_ID")
    .when(F.col("plant_id").isNull() | (F.trim("plant_id") == ""), "MISSING_PLANT_ID")
    .when(F.col("line_id").isNull() | (F.trim("line_id") == ""), "MISSING_LINE_ID")
    .when(F.col("production_date").isNull(), "INVALID_PRODUCTION_DATE")
    .when(F.col("planned_units").isNull() | (F.col("planned_units") <= 0), "INVALID_PLANNED_UNITS")
    .when(F.col("good_units").isNull() | (F.col("good_units") < 0), "INVALID_GOOD_UNITS")
    .when(F.col("good_units") > F.col("planned_units"), "GOOD_UNITS_EXCEED_PLAN")
)
production_checked = production_typed.withColumn("rejection_reason", production_reason)
replace_table(production_checked.filter(F.col("rejection_reason").isNull()).drop("rejection_reason"), "silver_production_orders")
replace_table(production_checked.filter(F.col("rejection_reason").isNotNull()), "quarantine_production_orders")

# 3. Quality inspections: preserve first-pass outcome and validate required keys/date.
raw_quality = spark.table(f"{CATALOG}.{SCHEMA}.bronze_quality_inspections")
quality_typed = raw_quality.withColumn("inspection_date", F.to_date("inspection_date"))
quality_reason = (
    F.when(F.col("inspection_id").isNull() | (F.trim("inspection_id") == ""), "MISSING_INSPECTION_ID")
    .when(F.col("plant_id").isNull() | (F.trim("plant_id") == ""), "MISSING_PLANT_ID")
    .when(F.col("line_id").isNull() | (F.trim("line_id") == ""), "MISSING_LINE_ID")
    .when(F.col("inspection_date").isNull(), "INVALID_INSPECTION_DATE")
    .when(~F.upper(F.col("first_pass_result")).isin("PASS", "FAIL"), "UNKNOWN_FIRST_PASS_RESULT")
)
quality_checked = quality_typed.withColumn("rejection_reason", quality_reason)
replace_table(quality_checked.filter(F.col("rejection_reason").isNull()).drop("rejection_reason"), "silver_quality_inspections")
replace_table(quality_checked.filter(F.col("rejection_reason").isNotNull()), "quarantine_quality_inspections")

# 4. Supplier receipts: cast quantities and receipt timestamps.
raw_supplier = spark.table(f"{CATALOG}.{SCHEMA}.bronze_supplier_receipts")
supplier_typed = (
    raw_supplier.withColumn("received_qty", F.col("received_qty").cast("long"))
    .withColumn("receipt_ts", F.to_timestamp("receipt_ts"))
)
supplier_reason = (
    F.when(F.col("receipt_id").isNull() | (F.trim("receipt_id") == ""), "MISSING_RECEIPT_ID")
    .when(F.col("supplier_id").isNull() | (F.trim("supplier_id") == ""), "MISSING_SUPPLIER_ID")
    .when(F.col("received_qty").isNull() | (F.col("received_qty") <= 0), "INVALID_RECEIVED_QUANTITY")
    .when(F.col("receipt_ts").isNull(), "INVALID_RECEIPT_TIMESTAMP")
)
supplier_checked = supplier_typed.withColumn("rejection_reason", supplier_reason)
replace_table(supplier_checked.filter(F.col("rejection_reason").isNull()).drop("rejection_reason"), "silver_supplier_receipts")
replace_table(supplier_checked.filter(F.col("rejection_reason").isNotNull()), "quarantine_supplier_receipts")

# 5. Dispatch: cast event timestamp and validate dispatch identity/status.
raw_dispatch = spark.table(f"{CATALOG}.{SCHEMA}.bronze_dispatch")
dispatch_typed = raw_dispatch.withColumn("dispatch_ts", F.to_timestamp("dispatch_ts"))
dispatch_reason = (
    F.when(F.col("dispatch_id").isNull() | (F.trim("dispatch_id") == ""), "MISSING_DISPATCH_ID")
    .when(F.col("vin_token").isNull() | (F.trim("vin_token") == ""), "MISSING_VIN_TOKEN")
    .when(F.col("dispatch_ts").isNull(), "INVALID_DISPATCH_TIMESTAMP")
    .when(F.col("status").isNull() | (F.trim("status") == ""), "MISSING_DISPATCH_STATUS")
)
dispatch_checked = dispatch_typed.withColumn("rejection_reason", dispatch_reason)
replace_table(dispatch_checked.filter(F.col("rejection_reason").isNull()).drop("rejection_reason"), "silver_dispatch")
replace_table(dispatch_checked.filter(F.col("rejection_reason").isNotNull()), "quarantine_dispatch")

print("Silver conformance completed")
for table in [
    "silver_machine_telemetry", "quarantine_machine_telemetry",
    "silver_production_orders", "quarantine_production_orders",
    "silver_quality_inspections", "quarantine_quality_inspections",
    "silver_supplier_receipts", "quarantine_supplier_receipts",
    "silver_dispatch", "quarantine_dispatch",
]:
    print(f"{table}: {spark.table(f'{CATALOG}.{SCHEMA}.{table}').count()} rows")
