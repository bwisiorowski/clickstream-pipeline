from pyspark.sql import SparkSession


def get_spark():
    return (
        SparkSession.builder.appName("pipeline")
        .config("spark.driver.memory", "4g")  # ingest runs out of memory on the default 1g
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
