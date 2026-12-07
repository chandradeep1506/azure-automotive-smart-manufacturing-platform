import pytest

from automotive_platform.kpis import (
    production_attainment,
    first_pass_yield,
    overall_equipment_effectiveness,
)


def test_production_attainment(spark):
    df = spark.createDataFrame(
        [("P1", "L1", "2026-01-01", 90, 100), ("P1", "L1", "2026-01-01", 10, 20)],
        ["plant_id", "line_id", "production_date", "good_units", "planned_units"],
    )
    row = production_attainment(df).first()
    assert row.good_units == 100 and row.planned_units == 120
    assert round(row.production_attainment, 3) == 0.833


def test_first_pass_yield_excludes_unknown_results(spark):
    df = spark.createDataFrame(
        [
            ("P1", "L1", "2026-01-01", "PASS"),
            ("P1", "L1", "2026-01-01", "FAIL"),
            ("P1", "L1", "2026-01-01", "UNKNOWN"),
        ],
        ["plant_id", "line_id", "inspection_date", "first_pass_result"],
    )
    row = first_pass_yield(df).first()
    assert row.passes == 1
    assert row.decided_inspections == 2
    assert row.first_pass_yield == 0.5


def test_oee_components_and_result(spark):
    df = spark.createDataFrame(
        [("P1", "L1", "2026-01-01", 100.0, 80.0, 60.0, 70, 63)],
        ["plant_id", "line_id", "production_date", "planned_minutes", "run_minutes",
         "ideal_cycle_seconds", "total_units", "good_units"],
    )
    row = overall_equipment_effectiveness(df).first()
    assert row.availability == 0.8
    assert row.performance == 0.875
    assert row.quality == 0.9
    assert round(row.oee, 3) == 0.63


def test_oee_rejects_missing_columns(spark):
    df = spark.createDataFrame([("P1",)], ["plant_id"])
    with pytest.raises(ValueError, match="Missing OEE columns"):
        overall_equipment_effectiveness(df)
