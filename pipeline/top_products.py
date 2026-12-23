from pyspark.sql import Window
from pyspark.sql import functions as F

from .spark import save_table


def top_products(spark, data="data"):
    purchases = spark.read.parquet(f"{data}/clean").where("event_type = 'purchase'")
    day = F.col("event_date").alias("day")
    category = F.substring_index("category_code", ".", 1).alias("category")
    products = purchases.groupBy(day, category, "product_id").agg(
        F.max("brand").alias("brand"),
        F.count("*").alias("sold"),
        F.sum("price").alias("sales"),
    )
    best = Window.partitionBy("day", "category").orderBy(F.desc("sold"), F.desc("sales"), "product_id")

    table = (
        products.withColumn("place", F.row_number().over(best))
        .where("place <= 10")
        .select("day", "category", "place", "product_id", "brand", "sold", "sales")
        .orderBy("day", "category", "place")
    )
    save_table(table, f"{data}/top_products.csv")
