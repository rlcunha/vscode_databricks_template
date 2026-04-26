from pyspark.sql import SparkSession


def get_local_spark(app_name: str = "DatabricksLocal") -> SparkSession:
    """Cria SparkSession local com suporte a Delta Lake para testes."""
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
