from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

REASON = """
    CASE
        WHEN product_id IS NULL OR category_id IS NULL
            OR user_id IS NULL OR user_session IS NULL THEN 'empty id'
        WHEN price IS NULL OR price <= 0 THEN 'wrong price'
        WHEN event_time IS NULL OR _corrupt_record IS NOT NULL THEN 'broken line'
        WHEN copy > 1 THEN 'duplicate'
    END
"""


def clean(spark, data="data"):
    events = spark.read.parquet(f"{data}/events").repartition("event_date")
    same_event = Window.partitionBy(events.columns).orderBy("event_time")
    events = (
        events.withColumn("copy", F.row_number().over(same_event))
        .withColumn("reject_reason", F.expr(REASON))
        .drop("copy")
        .cache()
    )

    valid = events.where("reject_reason IS NULL").drop("reject_reason", "_corrupt_record")
    valid = valid.fillna("unknown", ["category_code"])
    valid.write.partitionBy("event_date").parquet(f"{data}/clean", mode="overwrite")

    rejected = events.where("reject_reason IS NOT NULL")
    rejected.write.parquet(f"{data}/rejected", mode="overwrite")

    save_report(events, f"{data}/quality_report.csv")


def save_report(events, path):
    counts = events.groupBy("reject_reason").count()
    counts = counts.orderBy(F.desc("count"), "reject_reason").collect()
    total = sum(count for _, count in counts)

    lines = ["status,events,percent", f"total,{total},100.000"]
    for reason, count in counts:
        lines.append(f"{reason or 'valid'},{count},{100 * count / total:.3f}")

    report = "\n".join(lines)
    Path(path).write_text(report + "\n")
    print(report)
