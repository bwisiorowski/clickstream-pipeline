from pipeline.run_all import run_all
from pipeline.spark import get_spark

CSV = """\
event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session
2019-10-01 10:00:00 UTC,view,1,10,electronics.smartphone,apple,999.90,100,aaa
2019-10-01 10:05:00 UTC,cart,1,10,electronics.smartphone,apple,999.90,100,aaa
2019-10-01 10:10:00 UTC,purchase,1,10,electronics.smartphone,apple,999.90,100,aaa
2019-10-01 10:10:00 UTC,purchase,1,10,electronics.smartphone,apple,999.90,100,aaa
"""


def test_run_all_goes_from_csv_to_the_result_tables(tmp_path):
    (tmp_path / "2019-Oct.csv").write_text(CSV)

    spark = get_spark()
    run_all(spark, str(tmp_path))
    run_all(spark, str(tmp_path))  # a second run has to replace the results, not add to them

    def rows(name):
        return (tmp_path / f"{name}.csv").read_text().splitlines()[1:]

    assert rows("funnel") == ["electronics,1,1,1,100.0"]
    assert rows("visits") == ["2019-10-01,1,10.0,10.0,3.0"]
    assert rows("top_products") == ["2019-10-01,electronics,1,1,apple,1,999.90"]
    assert rows("quality_report")[0] == "total,4,100.000"

    steps = [row.split(",")[0] for row in rows("performance")]
    assert steps == ["ingest", "clean", "funnel", "visits", "top_products", "total"]
