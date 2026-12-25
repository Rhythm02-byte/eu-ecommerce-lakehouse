"""Bronze -> silver -> gold for Eurostat e-commerce tables (PySpark).

Uses only DataFrame operations that work on Databricks serverless compute (Spark Connect):
no RDDs, no caching, no cluster settings.
"""
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.series import DATASETS, EU27, EU27_AVERAGE, GEOS, SERIES

NUM = r"^\s*(-?\d+(\.\d+)?)"


class Store:
    """Where tables live. 'catalog.schema' = Unity Catalog tables; anything with a '/' = a local folder."""

    def __init__(self, spark: SparkSession, base: str, fmt: str = "delta"):
        self.spark, self.base, self.fmt = spark, base.rstrip("/"), fmt
        self.is_path = "/" in base

    def name(self, layer: str, table: str) -> str:
        return f"{self.base}/{layer}/{table}" if self.is_path else f"{self.base}.{layer}_{table}"

    def write(self, df: DataFrame, layer: str, table: str) -> DataFrame:
        """Overwrite the table and return it as stored, so later steps don't recompute it."""
        w = df.write.format(self.fmt).mode("overwrite").option("overwriteSchema", "true")
        w.save(self.name(layer, table)) if self.is_path else w.saveAsTable(self.name(layer, table))
        return self.read(layer, table)

    def read(self, layer: str, table: str) -> DataFrame:
        if self.is_path:
            return self.spark.read.format(self.fmt).load(self.name(layer, table))
        return self.spark.read.table(self.name(layer, table))


def bronze(store: Store, src: str, dataset: str) -> DataFrame:
    """Raw lines, untouched, plus where and when they were loaded."""
    df = store.spark.read.text(src).select(
        "value",
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"))
    return store.write(df, "bronze", dataset)


def silver(store: Store, dataset: str) -> DataFrame:
    """One row per (dimensions, year); ':' becomes NULL, status letters go to `flag`."""
    lines = store.read("bronze", dataset)
    is_header = F.col("value").startswith("freq,")
    head = lines.where(is_header).first()["value"].split("\t")
    dims = [d.split("\\")[0] for d in head[0].split(",")]
    years = [int(y) for y in head[1:]]

    parts = F.split("value", "\t")
    keys = F.split(parts.getItem(0), ",")
    cells = F.explode(F.array(*[
        F.struct(F.lit(y).alias("year"), parts.getItem(i + 1).alias("raw"))
        for i, y in enumerate(years)]))
    df = (lines.where(~is_header)
          .select(*[keys.getItem(i).alias(d) for i, d in enumerate(dims)], cells.alias("cell"))
          .select(*dims, "cell.year", "cell.raw"))

    num = F.regexp_extract("raw", NUM, 1)
    rest = F.trim(F.regexp_replace(F.regexp_replace("raw", NUM, ""), r"^\s*:", ""))
    df = (df.withColumn("value", F.when(F.length(num) > 0, num.cast("double")))
          .withColumn("flag", F.when(F.length(rest) > 0, rest))
          .withColumn("dataset", F.lit(dataset))
          .drop("raw"))
    return store.write(df, "silver", dataset)


BLOCKING = ("null_geo_or_year", "pct_out_of_range", "unreadable_cell", "duplicate_keys")


def quality_checks(df: DataFrame) -> dict:
    """Violation counts per rule. The rules in BLOCKING stop the pipeline; the last one only warns."""
    def count_if(cond):
        return F.count(F.when(cond, 1))

    pct = F.col("unit").startswith("PC_")
    keys = [c for c in df.columns if c not in ("value", "flag")]
    row = df.agg(
        count_if(F.col("geo").isNull() | F.col("year").isNull()).alias("null_geo_or_year"),
        count_if(pct & ((F.col("value") < 0) | (F.col("value") > 100))).alias("pct_out_of_range"),
        # Status flags are lower-case letters, or "@C" for confidential. Anything else is text we didn't understand.
        count_if(~F.col("flag").rlike("^([a-z]+|@C)$")).alias("unreadable_cell"),
    ).first().asDict()
    row["duplicate_keys"] = df.groupBy(*keys).count().where("count > 1").count()
    row["geo_without_values"] = (df.groupBy("geo").agg(F.count("value").alias("n"))
                                 .where("n = 0").count())
    return row


def gold(store: Store, geo_codes: str) -> None:
    """Star schema (fact_observation, dim_country, dim_indicator) and the Germany-vs-EU table."""
    spark = store.spark
    picked = []
    for s in SERIES:
        cond = F.col("geo").isin(GEOS) & F.col("value").isNotNull()
        for dim, code in s.filters.items():
            cond = cond & (F.col(dim) == code)
        picked.append(store.read("silver", s.dataset).where(cond).select(
            F.lit(s.key).alias("series_key"), "geo", "year", "value", "flag", "dataset"))
    fact = store.write(reduce(DataFrame.unionByName, picked), "gold", "fact_observation")

    # Two datasets feed ind_bought_12m, so check the key again after they are joined up.
    dup = fact.groupBy("series_key", "geo", "year").count().where("count > 1").count()
    if dup:
        raise ValueError(f"fact_observation: {dup} indicator/country/year keys appear more than once")

    names = spark.read.option("sep", "\t").schema("geo string, country string").csv(geo_codes)
    dim_country = (names.where(F.col("geo").isin(GEOS))
                   .withColumn("country", F.when(F.col("geo") == EU27_AVERAGE, "EU-27 average")
                               .otherwise(F.col("country")))
                   .withColumn("is_eu27", F.col("geo").isin(EU27))
                   .withColumn("is_aggregate", F.col("geo") == EU27_AVERAGE))
    store.write(dim_country, "gold", "dim_country")

    # The dict keeps one row per key, because ind_bought_12m is listed twice
    rows = {s.key: (s.key, s.label, s.side, s.unit) for s in SERIES}
    store.write(spark.createDataFrame(list(rows.values()), "series_key string, label string, side string, unit string"),
                "gold", "dim_indicator")

    def one(geo, name):
        return fact.where(F.col("geo") == geo).select(
            "series_key", "year", F.col("value").alias(name), F.col("flag").alias(f"{name}_flag"))
    kpi = (one("DE", "germany").join(one(EU27_AVERAGE, "eu27"), ["series_key", "year"])
           .withColumn("gap_pp", F.round(F.col("germany") - F.col("eu27"), 2)))
    store.write(kpi, "gold", "kpi_germany_vs_eu")


def run(spark: SparkSession, raw: str, base: str, fmt: str = "delta") -> dict:
    """Whole pipeline. Raises if a blocking quality rule fails; gold is then left as it was."""
    store, report = Store(spark, base, fmt), {}
    for ds in DATASETS:
        bronze(store, f"{raw}/{ds}.tsv", ds)
        report[ds] = quality_checks(silver(store, ds))

    # Saved before the failure check, so a failed run can still be looked at in the report
    rows = [(ds, rule, n, rule in BLOCKING) for ds, res in report.items() for rule, n in res.items()]
    store.write(spark.createDataFrame(rows, "dataset string, rule string, violations long, blocking boolean")
                .withColumn("checked_at", F.current_timestamp()), "gold", "dq_report")
    bad = [f"{ds}.{rule}={n}" for ds, rule, n, blocking in rows if blocking and n]
    if bad:
        raise ValueError("data quality failed: " + ", ".join(bad))

    gold(store, f"{raw}/codelist_GEO.tsv")
    return report
