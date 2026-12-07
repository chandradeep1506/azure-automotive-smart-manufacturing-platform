from automotive_platform.quality import validate_telemetry, deduplicate_telemetry

def test_validation_and_quarantine(spark):
    rows=[("e1","m1","2026-01-01T10:00:00","temp","72.5","C"),("e2",None,"2026-01-01T10:01:00","temp","73","C"),("e3","m1","bad","vib","0.2","mm/s"),("e4","m1","2026-01-01T10:03:00","temp","bad","C")]
    df=spark.createDataFrame(rows,["source_event_id","machine_id","event_ts","metric_name","metric_value","unit"])
    good,bad=validate_telemetry(df)
    assert good.count()==1 and bad.count()==3

def test_event_dedup(spark):
    df=spark.createDataFrame([("e1",),("e1",),("e2",)],["source_event_id"])
    assert deduplicate_telemetry(df).count()==2
