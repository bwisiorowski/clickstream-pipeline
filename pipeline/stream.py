from pyspark.sql import functions as F

from .spark import save_table


def stream(spark, data="data"):
    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribePattern", "events")  # unlike subscribe, it can start before the topic exists
        .option("startingOffsets", "earliest")
        .load()
    )
    count_per_hour(messages, data).trigger(processingTime="5 seconds").start().awaitTermination()


def count_per_hour(messages, data):
    messages.sparkSession.conf.set("spark.sql.shuffle.partitions", 1)  # the default 200 is slow for 24 rows
    event = F.from_json(F.col("value").cast("string"), "event_time TIMESTAMP, event_type STRING")
    events = messages.select(event.alias("event")).select("event.*")

    table = (
        events.groupBy(F.window("event_time", "1 hour").start.alias("hour"))
        .agg(
            F.count_if(F.col("event_type") == "view").alias("views"),
            F.count_if(F.col("event_type") == "cart").alias("carts"),
            F.count_if(F.col("event_type") == "purchase").alias("purchases"),
        )
        .orderBy("hour")
    )

    def save(table, _):
        save_table(table, f"{data}/stream.csv")
        table.unpersist()

    return table.writeStream.outputMode("complete").foreachBatch(save)
