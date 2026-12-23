import csv
from datetime import date

from pipeline.spark import get_spark
from pipeline.top_products import top_products

DAY_1, DAY_2 = date(2019, 10, 1), date(2019, 10, 2)

# products 1-11 cost 10, 20, ... 110; all sell once, product 1 sells twice
EVENTS = [(DAY_1, "electronics.clocks", "purchase", n, "casio", 10 * n) for n in range(1, 12)] + [
    (DAY_1, "electronics.clocks", "purchase", 1, "casio", 10),
    (DAY_1, "electronics.smartphone", "view", 99, "apple", 999),
    (DAY_2, "kids.toys", "purchase", 50, None, 5),
]


def test_top_products_keeps_ten_best_sellers_per_category_and_day(tmp_path):
    spark = get_spark()
    schema = "event_date date, category_code string, event_type string, product_id bigint, brand string, price int"
    spark.createDataFrame(EVENTS, schema).write.parquet(str(tmp_path / "clean"))

    top_products(spark, str(tmp_path))

    with open(tmp_path / "top_products.csv", newline="") as file:
        header, *rows = csv.reader(file)
    assert header == ["day", "category", "place", "product_id", "brand", "sold", "sales"]
    assert rows[0] == ["2019-10-01", "electronics", "1", "1", "casio", "2", "20"]
    assert [row[3] for row in rows[:10]] == ["1", "11", "10", "9", "8", "7", "6", "5", "4", "3"]
    assert rows[10:] == [["2019-10-02", "kids", "1", "50", "", "1", "5"]]
