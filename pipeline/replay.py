import time

from pyspark.sql import functions as F

DAY = "2019-10-03"


def replay(spark, data="data"):
    events = spark.read.parquet(f"{data}/clean").where(F.col("event_date") == DAY)
    for hour in range(24):
        messages = to_messages(events.where(F.hour("event_time") == hour))
        (
            messages.write.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("topic", "events")
            .save()
        )
        print(f"sent {DAY} {hour:02}:00")
        time.sleep(3)


def to_messages(events):
    return events.select(F.to_json(F.struct("*")).alias("value"))
