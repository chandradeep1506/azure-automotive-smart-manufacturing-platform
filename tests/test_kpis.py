from automotive_platform.kpis import production_attainment

def test_production_attainment(spark):
    df=spark.createDataFrame([("P1","L1","2026-01-01",90,100),("P1","L1","2026-01-01",10,20)],["plant_id","line_id","production_date","good_units","planned_units"])
    row=production_attainment(df).first()
    assert row.good_units==100 and row.planned_units==120
    assert round(row.production_attainment,3)==0.833
