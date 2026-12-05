"""Bronze -> silver -> gold for Eurostat e-commerce tables (PySpark).

Every function takes a SparkSession and plain paths, so the same code runs on
Databricks (abfss:// paths, Delta) and in CI (local paths, parquet).
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

NUM = r"^\s*(-?\d+(\.\d+)?)"
AGGREGATE = "EU27_2020"


def bronze(spark: SparkSession, src: str, dest: str, fmt: str = "delta") -> DataFrame:
    """Raw lines, untouched, plus where and when they were loaded."""
    df = (spark.read.text(src)
          .withColumn("_source_file", F.input_file_name())
          .withColumn("_ingested_at", F.current_timestamp()))
    df.write.format(fmt).mode("overwrite").save(dest)
    return df


def silver(spark: SparkSession, bronze_path: str, dest: str, dataset: str,
           fmt: str = "delta") -> DataFrame:
    """One row per (dimensions, year); ':' becomes NULL, status letters go to `flag`."""
    lines = spark.read.format(fmt).load(bronze_path)
    header = lines.where(F.col("value").startswith("freq,")).first()["value"]
    head_parts = header.split("\t")
    dims = [d.split("\\")[0] for d in head_parts[0].split(",")]
    years = [y.strip() for y in head_parts[1:]]

    parts = F.split(F.col("value"), "\t")
    keys = F.split(parts.getItem(0), ",")
    cells = F.explode(F.array(*[
        F.struct(F.lit(int(y)).alias("year"), parts.getItem(i + 1).alias("raw"))
        for i, y in enumerate(years)]))

    df = (lines.where(~F.col("value").startswith("freq,"))
          .select(*[keys.getItem(i).alias(d) for i, d in enumerate(dims)],
                  cells.alias("cell"))
          .select(*dims, F.col("cell.year").alias("year"), F.col("cell.raw").alias("raw")))

    num = F.regexp_extract("raw", NUM, 1)
    rest = F.trim(F.regexp_replace(F.regexp_replace("raw", NUM, ""), r"^\s*:", ""))
    df = (df.withColumn("value", F.when(F.length(num) > 0, num.cast("double")))
          .withColumn("flag", F.when(F.length(rest) > 0, rest))
          .withColumn("dataset", F.lit(dataset))
          .drop("raw"))
    df.write.format(fmt).mode("overwrite").save(dest)
    return df


def quality_checks(df: DataFrame) -> dict:
    """Violation counts per rule. Rules 1-3 block the pipeline; rule 4 only warns."""
    pct = F.col("unit").startswith("PC_")
    dup_keys = [c for c in df.columns if c not in ("value", "flag")]
    return {
        "null_geo_or_year": df.where(F.col("geo").isNull() | F.col("year").isNull()).count(),
        "pct_out_of_range": df.where(pct & ((F.col("value") < 0) | (F.col("value") > 100))).count(),
        "duplicate_keys": df.groupBy(*dup_keys).count().where("count > 1").count(),
        "all_values_missing_for_geo(warn)": df.groupBy("geo").agg(F.count("value").alias("n"))
                                              .where("n = 0").count(),
    }


BLOCKING = ("null_geo_or_year", "pct_out_of_range", "duplicate_keys")


def gold(spark: SparkSession, silver_paths: list, geo_codes: str, dest: str,
         fmt: str = "delta") -> None:
    """Star schema (fact + dim_geo) and the Germany-vs-EU KPI table for Power BI."""
    fact = None
    for p in silver_paths:
        d = spark.read.format(fmt).load(p).select(
            "dataset", "indic_is", "ind_type", "unit", "geo", "year", "value", "flag")
        fact = d if fact is None else fact.unionByName(d)
    fact = fact.where(F.col("value").isNotNull())

    names = (spark.read.option("sep", "\t").csv(geo_codes)
             .toDF("geo", "geo_name"))
    dim_geo = (fact.select("geo").distinct()
               .join(names, "geo", "left")
               .withColumn("is_aggregate", F.col("geo").startswith("EU")))

    de = fact.where("geo = 'DE'").select(
        "indic_is", "ind_type", "unit", "year", F.col("value").alias("germany"))
    eu = fact.where(f"geo = '{AGGREGATE}'").select(
        "indic_is", "ind_type", "unit", "year", F.col("value").alias("eu27"))
    kpi = (de.join(eu, ["indic_is", "ind_type", "unit", "year"])
           .withColumn("gap_pp", F.round(F.col("germany") - F.col("eu27"), 2)))

    for name, d in (("fact_indicator", fact), ("dim_geo", dim_geo), ("kpi_germany_vs_eu", kpi)):
        d.write.format(fmt).mode("overwrite").save(f"{dest}/{name}")


def run(spark, raw: str, base: str, fmt: str = "delta",
        datasets=("isoc_ec_ib20", "isoc_ec_esels")) -> dict:
    """Whole pipeline. Raises if a blocking quality rule fails."""
    report, silver_paths = {}, []
    for ds in datasets:
        bronze(spark, f"{raw}/{ds}.tsv", f"{base}/bronze/{ds}", fmt)
        s = silver(spark, f"{base}/bronze/{ds}", f"{base}/silver/{ds}", ds, fmt)
        report[ds] = quality_checks(s)
        bad = {k: v for k, v in report[ds].items() if k in BLOCKING and v}
        if bad:
            raise ValueError(f"data quality failed for {ds}: {bad}")
        silver_paths.append(f"{base}/silver/{ds}")
    gold(spark, silver_paths, f"{raw}/codelist_GEO.tsv", f"{base}/gold", fmt)
    return report
