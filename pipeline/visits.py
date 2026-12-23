from pyspark.sql import functions as F

from .spark import save_table


def visits(spark, data="data"):
    events = spark.read.parquet(f"{data}/clean")
    per_visit = events.groupBy("user_id", F.session_window("event_time", "30 minutes")).agg(
        F.min("event_time").alias("start"),
        F.max("event_time").alias("end"),
        F.count("*").alias("events"),
    )
    minutes = (F.unix_timestamp("end") - F.unix_timestamp("start")) / 60

    table = (
        per_visit.groupBy(F.to_date("start").alias("day"))
        .agg(
            F.count("*").alias("visits"),
            F.round(F.avg(minutes), 2).alias("avg_minutes"),
            F.round(F.median(minutes), 2).alias("median_minutes"),
            F.round(F.avg("events"), 2).alias("avg_events"),
        )
        .orderBy("day")
    )
    save_table(table, f"{data}/visits.csv")
