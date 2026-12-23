from pipeline.spark import get_spark
from pipeline.visits import visits

EVENTS = [
    (1, "2019-10-01 10:00:00"),
    (1, "2019-10-01 10:30:00"),
    (1, "2019-10-01 11:00:01"),
    (2, "2019-10-01 23:50:00"),
    (2, "2019-10-02 00:10:00"),
    (3, "2019-10-02 12:00:00"),
]

VISITS = """\
day,visits,avg_minutes,median_minutes,avg_events
2019-10-01,3,16.67,20.0,1.67
2019-10-02,1,0.0,0.0,1.0
"""


def test_break_longer_than_30_minutes_starts_a_new_visit(tmp_path):
    spark = get_spark()
    events = spark.createDataFrame(EVENTS, "user_id bigint, event_time string")
    events = events.withColumn("event_time", events.event_time.cast("timestamp"))
    events.write.parquet(str(tmp_path / "clean"))

    visits(spark, str(tmp_path))

    assert (tmp_path / "visits.csv").read_text() == VISITS
