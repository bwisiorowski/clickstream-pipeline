import csv

from pyspark.sql import SparkSession


def get_spark():
    return (
        SparkSession.builder.appName("pipeline")
        .config("spark.driver.memory", "8g")  # clean caches all events, too much for 4g
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.maxConcurrentOutputFileWriters", "4")  # avoids an extra sort before writing
        .getOrCreate()
    )


def save_table(table, path):
    table.cache().show(31)
    with open(path, "w", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(table.columns)
        writer.writerows(table.collect())
