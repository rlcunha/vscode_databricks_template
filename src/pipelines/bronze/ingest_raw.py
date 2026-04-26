import dlt
from pyspark.sql import functions as F

catalog = spark.conf.get("catalog", "main")
bronze_schema = spark.conf.get("bronze_schema", "bronze")


@dlt.table(
    name=f"{catalog}.{bronze_schema}.raw_events",
    comment="Ingestão bruta de eventos — sem transformações",
    table_properties={"quality": "bronze", "pipelines.reset.allowed": "true"},
)
def raw_events():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation", f"/mnt/checkpoints/{catalog}/bronze/raw_events/schema")
        .load("/mnt/landing/events/")
        .withColumn("_ingest_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )
