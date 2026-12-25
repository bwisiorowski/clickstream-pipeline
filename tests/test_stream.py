from pipeline.replay import to_messages
from pipeline.spark import get_spark
from pipeline.stream import count_per_hour

FIRST = [
    ("2019-10-03 17:59:59", "view"),
    ("2019-10-03 18:00:00", "view"),
    ("2019-10-03 18:30:00", "cart"),
]
LATER = [
    ("2019-10-03 18:59:59", "purchase"),
    ("2019-10-03 17:10:00", "view"),
]

STREAM = """\
hour,views,carts,purchases
2019-10-03 17:00:00,2,0,0
2019-10-03 18:00:00,1,1,1
"""


def test_stream_adds_later_events_to_the_right_hour(tmp_path):
    spark = get_spark()
    folder = str(tmp_path / "messages")

    def send(rows):
        events = spark.createDataFrame(rows, "event_time string, event_type string")
        events = events.withColumn("event_time", events.event_time.cast("timestamp"))
        to_messages(events).write.mode("append").text(folder)

    send(FIRST)
    query = count_per_hour(spark.readStream.text(folder), str(tmp_path)).start()
    query.processAllAvailable()
    send(LATER)
    query.processAllAvailable()
    query.stop()

    assert (tmp_path / "stream.csv").read_text() == STREAM
