"""Databricks job entry point:  python run.py --raw abfss://raw@acct.dfs... --base abfss://..."""
import argparse
import json

from pyspark.sql import SparkSession

from lakehouse.pipeline import run


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True, help="folder with the Eurostat .tsv files")
    ap.add_argument("--base", required=True, help="root for bronze/silver/gold output")
    ap.add_argument("--format", default="delta")
    ap.add_argument("--account", help="storage account name (to set the access key)")
    ap.add_argument("--key-secret", help="Databricks secret as scope/key holding the account key")
    a = ap.parse_args()

    spark = SparkSession.builder.getOrCreate()
    if a.account and a.key_secret:
        from pyspark.dbutils import DBUtils  # only exists on Databricks
        scope, key = a.key_secret.split("/", 1)
        spark.conf.set(f"fs.azure.account.key.{a.account}.dfs.core.windows.net",
                       DBUtils(spark).secrets.get(scope, key))
    print(json.dumps(run(spark, a.raw, a.base, a.format), indent=2))


if __name__ == "__main__":
    main()
