from pyspark.sql import functions as F

SCHEMA = """
    event_time TIMESTAMP,
    event_type STRING,
    product_id BIGINT,
    category_id BIGINT,
    category_code STRING,
    brand STRING,
    price DECIMAL(10, 2),
    user_id BIGINT,
    user_session STRING,
    _corrupt_record STRING
"""


def ingest(spark, data="data"):
    target = f"{data}/events"
    events = spark.read.csv(
        f"{data}/2019-Oct.csv",
        schema=SCHEMA,
        header=True,
        timestampFormat="yyyy-MM-dd HH:mm:ss 'UTC'",
    )
    events = events.withColumn("event_date", F.to_date("event_time"))
    events.write.partitionBy("event_date").parquet(target, mode="overwrite")

    print(f"{spark.read.parquet(target).count():,} events saved to {target}")
