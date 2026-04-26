import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

catalog = spark.conf.get("catalog", "main")
bronze_schema = spark.conf.get("bronze_schema", "bronze")
silver_schema = spark.conf.get("silver_schema", "silver")


@dlt.table(
    name=f"{catalog}.{silver_schema}.events_cleaned",
    comment="Eventos limpos com validações de qualidade",
    table_properties={"quality": "silver"},
)
@dlt.expect_or_drop("event_id não nulo", "event_id IS NOT NULL")
@dlt.expect_or_drop("timestamp válido", "event_timestamp IS NOT NULL")
@dlt.expect("valor positivo", "value >= 0")
def events_cleaned():
    return (
        dlt.read_stream(f"{catalog}.{bronze_schema}.raw_events")
        .withColumn("event_timestamp", F.col("event_timestamp").cast(TimestampType()))
        .withColumn("event_date", F.to_date("event_timestamp"))
        .withColumn("value", F.col("value").cast("double"))
        .drop("_source_file")
    )
