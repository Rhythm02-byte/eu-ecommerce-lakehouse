"""Databricks job entry point (console script `lakehouse-run`)."""
import argparse
import json

from pyspark.sql import SparkSession

from lakehouse.pipeline import run


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True, help="folder with the .tsv files, e.g. /Volumes/workspace/euecom/raw")
    ap.add_argument("--base", required=True, help="catalog.schema for the output tables")
    a = ap.parse_args()
    print(json.dumps(run(SparkSession.builder.getOrCreate(), a.raw, a.base), indent=2))


if __name__ == "__main__":
    main()
