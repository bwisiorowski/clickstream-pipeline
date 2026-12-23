import csv

from pyspark.sql import SparkSession


def get_spark():
    return (
        SparkSession.builder.appName("pipeline")
        .config("spark.driver.memory", "4g")  # ingest runs out of memory on the default 1g
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def save_table(table, path):
    table.cache().show(31)
    with open(path, "w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(table.columns)
        writer.writerows(table.collect())
