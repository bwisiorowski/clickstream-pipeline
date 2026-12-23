import argparse

from pyspark.sql import SparkSession


def check():
    spark = SparkSession.builder.appName("pipeline").getOrCreate()
    print(spark.range(10).count())
    spark.stop()


steps = {"check": check}

parser = argparse.ArgumentParser(prog="python -m pipeline")
parser.add_argument("step", choices=steps)
args = parser.parse_args()

steps[args.step]()
