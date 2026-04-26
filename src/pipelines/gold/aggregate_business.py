import dlt
from pyspark.sql import functions as F

catalog = spark.conf.get("catalog", "main")
silver_schema = spark.conf.get("silver_schema", "silver")
gold_schema = spark.conf.get("gold_schema", "gold")


@dlt.table(
    name=f"{catalog}.{gold_schema}.daily_summary",
    comment="Resumo diário de eventos para consumo analítico",
    table_properties={"quality": "gold"},
)
def daily_summary():
    return (
        dlt.read(f"{catalog}.{silver_schema}.events_cleaned")
        .groupBy("event_date", "event_type")
        .agg(
            F.count("event_id").alias("total_events"),
            F.sum("value").alias("total_value"),
            F.avg("value").alias("avg_value"),
            F.min("value").alias("min_value"),
            F.max("value").alias("max_value"),
        )
        .withColumn("_updated_at", F.current_timestamp())
    )
