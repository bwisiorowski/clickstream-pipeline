from pipeline.clean import clean
from pipeline.ingest import ingest
from pipeline.spark import get_spark

CSV = """\
event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session
2019-10-01 10:00:00 UTC,view,1,10,electronics.smartphone,apple,999.90,100,aaa
2019-10-01 10:00:00 UTC,view,1,10,electronics.smartphone,apple,999.90,100,aaa
2019-10-01 10:00:01 UTC,view,1,10,electronics.smartphone,apple,999.90,100,aaa
2019-10-02 11:00:00 UTC,purchase,2,20,,,5.00,101,bbb
2019-10-02 12:00:00 UTC,view,3,10,electronics.smartphone,apple,0.00,102,ccc
2019-10-02 12:00:01 UTC,view,4,10,electronics.smartphone,apple,free,102,ccc
2019-10-02 13:00:00 UTC,view,5,10,electronics.smartphone,apple,10.00,103,
yesterday,view,6,10,electronics.smartphone,apple,10.00,104,ddd
"""

REPORT = """\
status,events,percent
total,8,100.000
valid,3,37.500
wrong price,2,25.000
broken line,1,12.500
duplicate,1,12.500
empty id,1,12.500
"""


def test_clean_rejects_bad_events_with_a_reason(tmp_path):
    source = tmp_path / "events.csv"
    source.write_text(CSV)

    spark = get_spark()
    ingest(spark, str(source), str(tmp_path / "events"))
    clean(spark, str(tmp_path))

    valid = spark.read.parquet(str(tmp_path / "clean")).orderBy("event_time").collect()
    assert [(r.product_id, r.category_code) for r in valid] == [
        (1, "electronics.smartphone"),
        (1, "electronics.smartphone"),
        (2, "unknown"),
    ]

    rejected = spark.read.parquet(str(tmp_path / "rejected")).orderBy("product_id").collect()
    assert [(r.product_id, r.reject_reason) for r in rejected] == [
        (1, "duplicate"),
        (3, "wrong price"),
        (4, "wrong price"),
        (5, "empty id"),
        (6, "broken line"),
    ]

    assert (tmp_path / "quality_report.csv").read_text() == REPORT
