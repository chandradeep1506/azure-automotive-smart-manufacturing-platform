from pyspark.sql import functions as F


def production_attainment(df):
    """Good units divided by planned units; undefined when the plan is zero."""
    return (
        df.groupBy("plant_id", "line_id", "production_date")
        .agg(
            F.sum("good_units").alias("good_units"),
            F.sum("planned_units").alias("planned_units"),
        )
        .withColumn(
            "production_attainment",
            F.when(F.col("planned_units") > 0, F.col("good_units") / F.col("planned_units")),
        )
    )


def first_pass_yield(df):
    """PASS inspections / PASS+FAIL inspections; unknown outcomes are excluded."""
    return (
        df.groupBy("plant_id", "line_id", "inspection_date")
        .agg(
            F.sum(F.when(F.upper(F.col("first_pass_result")) == "PASS", 1).otherwise(0)).alias("passes"),
            F.sum(F.when(F.upper(F.col("first_pass_result")).isin("PASS", "FAIL"), 1).otherwise(0)).alias("decided_inspections"),
        )
        .withColumn(
            "first_pass_yield",
            F.when(
                F.col("decided_inspections") > 0,
                F.col("passes") / F.col("decided_inspections"),
            ),
        )
    )


def overall_equipment_effectiveness(df):
    """Calculate OEE = availability * performance * quality.

    Expected columns: plant_id, line_id, production_date, planned_minutes,
    run_minutes, ideal_cycle_seconds, total_units, good_units.
    Quality is good/total units. Availability is run/planned time.
    Performance is ideal production time/run time. Components are not capped;
    values above 1.0 should be investigated as source/standard anomalies.
    """
    required = [
        "plant_id", "line_id", "production_date", "planned_minutes",
        "run_minutes", "ideal_cycle_seconds", "total_units", "good_units",
    ]
    missing = [column for column in required if column not in df.columns]
    if missing:
        raise ValueError(f"Missing OEE columns: {missing}")

    totals = df.groupBy("plant_id", "line_id", "production_date").agg(
        F.sum("planned_minutes").alias("planned_minutes"),
        F.sum("run_minutes").alias("run_minutes"),
        F.sum(F.col("ideal_cycle_seconds") * F.col("total_units") / 60.0).alias("ideal_production_minutes"),
        F.sum("total_units").alias("total_units"),
        F.sum("good_units").alias("good_units"),
    )
    return (
        totals
        .withColumn("availability", F.when(F.col("planned_minutes") > 0, F.col("run_minutes") / F.col("planned_minutes")))
        .withColumn("performance", F.when(F.col("run_minutes") > 0, F.col("ideal_production_minutes") / F.col("run_minutes")))
        .withColumn("quality", F.when(F.col("total_units") > 0, F.col("good_units") / F.col("total_units")))
        .withColumn("oee", F.col("availability") * F.col("performance") * F.col("quality"))
    )
