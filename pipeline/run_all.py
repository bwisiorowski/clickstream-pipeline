import time

from .clean import clean
from .funnel import funnel
from .ingest import ingest
from .spark import save_table
from .top_products import top_products
from .visits import visits


def run_all(spark, data="data"):
    times = []
    for step in (ingest, clean, funnel, visits, top_products):
        print(f"\n{step.__name__}:", flush=True)
        start = time.perf_counter()
        step(spark, data)
        spark.catalog.clearCache()
        times.append((step.__name__, round(time.perf_counter() - start, 1)))
    times.append(("total", round(sum(seconds for _, seconds in times), 1)))

    save_table(spark.createDataFrame(times, "step string, seconds double"), f"{data}/performance.csv")
