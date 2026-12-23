import csv

from pyspark.sql import functions as F


def funnel(spark, data="data"):
    events = spark.read.parquet(f"{data}/clean")
    category = F.substring_index("category_code", ".", 1).alias("category")
    people = events.select(category, "event_type", "user_id").distinct()

    table = (
        people.groupBy("category")
        .pivot("event_type", ["view", "cart", "purchase"])
        .count()
        .fillna(0)
        .toDF("category", "viewers", "cart_users", "buyers")
        .withColumn("conversion_percent", F.round(100 * F.try_divide("buyers", "viewers"), 2))
        .orderBy(F.desc("conversion_percent"))
        .cache()
    )
    table.show()

    with open(f"{data}/funnel.csv", "w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(table.columns)
        writer.writerows(table.collect())
