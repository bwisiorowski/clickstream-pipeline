from pipeline.funnel import funnel
from pipeline.spark import get_spark

EVENTS = [
    ("electronics.smartphone", "view", 1),
    ("electronics.smartphone", "view", 1),
    ("electronics.clocks", "view", 1),
    ("electronics.clocks", "view", 2),
    ("electronics.clocks", "cart", 2),
    ("electronics.clocks", "purchase", 2),
    ("unknown", "view", 1),
    ("kids.toys", "purchase", 3),
]

FUNNEL = """\
category,viewers,cart_users,buyers,conversion_percent
electronics,2,1,1,50.0
unknown,1,0,0,0.0
kids,0,0,1,
"""


def test_funnel_counts_each_person_once_per_main_category(tmp_path):
    spark = get_spark()
    events = spark.createDataFrame(EVENTS, "category_code string, event_type string, user_id bigint")
    events.write.parquet(str(tmp_path / "clean"))

    funnel(spark, str(tmp_path))

    assert (tmp_path / "funnel.csv").read_text() == FUNNEL
