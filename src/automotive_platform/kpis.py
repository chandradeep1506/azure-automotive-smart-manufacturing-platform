from pyspark.sql import functions as F

def production_attainment(df):
    return (df.groupBy("plant_id", "line_id", "production_date")
        .agg(F.sum("good_units").alias("good_units"), F.sum("planned_units").alias("planned_units"))
        .withColumn("production_attainment", F.when(F.col("planned_units") > 0, F.col("good_units") / F.col("planned_units"))))

def first_pass_yield(df):
    return (df.groupBy("plant_id", "line_id", "inspection_date")
        .agg(F.sum(F.when(F.col("first_pass_result") == "PASS", 1).otherwise(0)).alias("passes"), F.count("*").alias("inspections"))
        .withColumn("first_pass_yield", F.when(F.col("inspections") > 0, F.col("passes") / F.col("inspections"))))
