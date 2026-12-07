import pytest
from pyspark.sql import SparkSession
@pytest.fixture(scope="session")
def spark():
    s = SparkSession.builder.master("local[2]").appName("automotive-tests").config("spark.ui.enabled","false").getOrCreate()
    yield s
    s.stop()
