from decimal import Decimal

from pipeline.ingest import ingest
from pipeline.spark import get_spark

CSV = """\
event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session
2019-10-01 23:59:59 UTC,view,1,10,electronics.smartphone,apple,999.90,100,aaa
2019-10-02 00:00:00 UTC,purchase,2,20,,,5.00,101,bbb
2019-10-02 12:00:00 UTC,view,3,10,electronics.smartphone,,free,102,ccc
"""


def test_ingest_keeps_every_event_under_its_day(tmp_path):
    source = tmp_path / "events.csv"
    target = tmp_path / "events"
    source.write_text(CSV)

    spark = get_spark()
    ingest(spark, str(source), str(target))

    days = sorted(path.name for path in target.glob("event_date=*"))
    assert days == ["event_date=2019-10-01", "event_date=2019-10-02"]

    rows = spark.read.parquet(str(target)).orderBy("event_time").collect()
    assert [(r.product_id, str(r.event_date), r.price) for r in rows] == [
        (1, "2019-10-01", Decimal("999.90")),
        (2, "2019-10-02", Decimal("5.00")),
        (3, "2019-10-02", None),
    ]
    assert rows[2]["_corrupt_record"] == CSV.splitlines()[3]
