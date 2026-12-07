import pytest

from automotive_platform.quality import validate_telemetry, deduplicate_telemetry


def test_validation_and_quarantine(spark):
    rows = [
        ("e1", "m1", "2026-01-01T10:00:00", "temp", "72.5", "C"),
        ("e2", None, "2026-01-01T10:01:00", "temp", "73", "C"),
        ("e3", "m1", "bad", "vib", "0.2", "mm/s"),
        ("e4", "m1", "2026-01-01T10:03:00", "temp", "bad", "C"),
        ("e5", "m1", "2026-01-01T10:04:00", "temp", "NaN", "C"),
        (" ", "m1", "2026-01-01T10:05:00", "temp", "74", "C"),
    ]
    df = spark.createDataFrame(
        rows,
        ["source_event_id", "machine_id", "event_ts", "metric_name", "metric_value", "unit"],
    )
    good, bad = validate_telemetry(df)
    assert good.count() == 1
    assert bad.count() == 5
    assert {row.rejection_reason for row in bad.select("rejection_reason").collect()} >= {
        "MISSING_MACHINE_ID", "INVALID_EVENT_TIMESTAMP", "INVALID_METRIC_VALUE", "MISSING_EVENT_ID"
    }


def test_event_dedup_prefers_latest_ingestion(spark):
    df = spark.createDataFrame(
        [
            ("e1", "old", "2026-01-01T10:00:00"),
            ("e1", "new", "2026-01-01T10:05:00"),
            ("e2", "only", "2026-01-01T10:02:00"),
        ],
        ["source_event_id", "payload", "ingest_ts"],
    )
    result = deduplicate_telemetry(df)
    assert result.count() == 2
    assert result.filter("source_event_id = 'e1'").first().payload == "new"


def test_dedup_retains_unkeyed_rows(spark):
    df = spark.createDataFrame(
        [(None, "a"), (None, "b")],
        "source_event_id STRING, payload STRING",
    )
    assert deduplicate_telemetry(df).count() == 2


def test_validation_requires_contract_columns(spark):
    df = spark.createDataFrame([("e1",)], ["source_event_id"])
    with pytest.raises(ValueError, match="Missing required columns"):
        validate_telemetry(df)
