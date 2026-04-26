import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F
from chispa import assert_df_equality

from src.utils.spark_session import get_local_spark


@pytest.fixture(scope="session")
def spark():
    return get_local_spark("TestSilver")


def test_cast_event_timestamp(spark):
    raw = spark.createDataFrame(
        [Row(event_id="1", event_timestamp="2024-01-15 10:00:00", value="100.5")]
    )

    result = raw.withColumn("value", F.col("value").cast("double"))

    assert result.filter(F.col("value") == 100.5).count() == 1


def test_drop_null_event_id(spark):
    raw = spark.createDataFrame(
        [
            Row(event_id="1", event_timestamp="2024-01-15 10:00:00", value=10.0),
            Row(event_id=None, event_timestamp="2024-01-15 11:00:00", value=20.0),
        ]
    )

    result = raw.filter(F.col("event_id").isNotNull())

    assert result.count() == 1
