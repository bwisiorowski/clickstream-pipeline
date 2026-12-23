import argparse

from .clean import clean
from .funnel import funnel
from .ingest import ingest
from .run_all import run_all
from .spark import get_spark
from .top_products import top_products
from .visits import visits


def check(spark):
    print(spark.range(10).count())


steps = {
    "check": check,
    "ingest": ingest,
    "clean": clean,
    "funnel": funnel,
    "visits": visits,
    "top_products": top_products,
    "all": run_all,
}

parser = argparse.ArgumentParser(prog="python -m pipeline")
parser.add_argument("step", choices=steps)
args = parser.parse_args()

spark = get_spark()
steps[args.step](spark)
spark.stop()
