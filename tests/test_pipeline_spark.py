"""Needs PySpark and Java; skipped where they are missing (runs in CI)."""
import csv
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("pyspark")


def java_works():
    """macOS ships a placeholder `java` that only prints an install hint, so run it."""
    home = os.environ.get("JAVA_HOME")
    java = str(Path(home, "bin", "java")) if home else shutil.which("java")
    if java is None:
        return False
    try:
        return subprocess.run([java, "-version"], capture_output=True, timeout=30).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


# In CI a missing Java must fail the run, not skip these tests unnoticed.
if not os.environ.get("CI") and not java_works():
    pytest.skip("Java not installed", allow_module_level=True)

from delta import configure_spark_with_delta_pip  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lakehouse import pipeline  # noqa: E402
from lakehouse.parse import parse_header, parse_line  # noqa: E402
from lakehouse.series import DATASETS  # noqa: E402

# Spark must start its workers with this Python, not whichever python3 is on the PATH
os.environ["PYSPARK_PYTHON"] = sys.executable

DATA = Path("tests/data")
# RAW_DIR=<folder with the full Eurostat files> runs the same checks on the real download
RAW = Path(os.environ.get("RAW_DIR", DATA / "eurostat")).resolve()


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("spark")
    s = configure_spark_with_delta_pip(
        SparkSession.builder.master("local[4]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.ansi.enabled", "true")  # serverless compute runs in ANSI mode
        .config("spark.sql.warehouse.dir", str(tmp / "warehouse"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    ).getOrCreate()
    yield s
    s.stop()


@pytest.fixture(scope="module")
def result(spark, tmp_path_factory):
    """The whole pipeline, run once on real Eurostat lines."""
    base = str(tmp_path_factory.mktemp("lake"))
    report = pipeline.run(spark, str(RAW), base)
    return pipeline.Store(spark, base), report


def read_csv(name):
    with open(DATA / name) as f:
        return list(csv.DictReader(f))


def test_fact_matches_postgres_project(result):
    store, _ = result
    got = {(r.series_key, r.geo, r.year): (r.value, r.flag, r.dataset)
           for r in store.read("gold", "fact_observation").collect()}
    want = {(r["series_key"], r["geo"], int(r["year"])): (float(r["value"]), r["flag"] or None, r["dataset"])
            for r in read_csv("expected_fact_observation.csv")}
    assert len(want) == 2395
    assert got == want


def test_germany_vs_eu_matches_postgres_project(result):
    store, _ = result
    got = {(r.series_key, r.year): r.gap_pp for r in store.read("gold", "kpi_germany_vs_eu").collect()}
    want = {(r["series_key"], int(r["year"])): float(r["gap_pp"])
            for r in read_csv("expected_germany_vs_eu.csv") if r["gap_pp"]}
    assert got == pytest.approx(want, abs=0.011)  # float vs numeric rounding on exact halves


def test_dimensions_cover_the_fact_table(result):
    store, _ = result
    fact = store.read("gold", "fact_observation")
    country, indicator = store.read("gold", "dim_country"), store.read("gold", "dim_indicator")
    assert (country.count(), indicator.count()) == (28, 9)
    assert fact.join(country, "geo", "left_anti").count() == 0
    assert fact.join(indicator, "series_key", "left_anti").count() == 0


def test_quality_report_is_saved_and_clean(result):
    store, report = result
    assert set(report) == set(DATASETS)
    rows = store.read("gold", "dq_report").collect()
    assert len(rows) == 5 * len(DATASETS)
    assert [r for r in rows if r.blocking and r.violations] == []


def test_silver_matches_pure_python_parser(result):
    store, _ = result
    ds = "isoc_ec_ib20"
    lines = (RAW / f"{ds}.tsv").read_text().splitlines()
    dims, years = parse_header(lines[0])
    want = {tuple(r[d] for d in dims) + (r["year"],): (r["value"], r["flag"])
            for ln in lines[1:] for r in parse_line(dims, years, ln)}
    got = {tuple(r[d] for d in dims) + (r["year"],): (r["value"], r["flag"])
           for r in store.read("silver", ds).collect()}
    assert got == want


def test_quality_rules_catch_bad_rows(result):
    store, _ = result
    row = store.read("silver", "isoc_ec_ib20").where("value IS NOT NULL").limit(1)
    assert pipeline.quality_checks(row.withColumn("value", F.lit(150.0)))["pct_out_of_range"] == 1
    assert pipeline.quality_checks(row.withColumn("flag", F.lit("n/a")))["unreadable_cell"] == 1
    assert pipeline.quality_checks(row.withColumn("geo", F.lit(None).cast("string")))["null_geo_or_year"] == 1
    assert pipeline.quality_checks(row.unionAll(row))["duplicate_keys"] == 1


def test_bad_file_stops_before_gold(spark, tmp_path):
    raw = tmp_path / "raw"
    shutil.copytree(DATA / "eurostat", raw)
    f = raw / "isoc_ec_esels.tsv"
    head, first, rest = f.read_text().split("\n", 2)
    key = first.split("\t")[0]
    f.write_text("\n".join([head, "\t".join([key] + ["n/a "] * (len(head.split("\t")) - 1)), rest]))
    base = str(tmp_path / "lake")
    with pytest.raises(ValueError, match="isoc_ec_esels.unreadable_cell"):
        pipeline.run(spark, str(raw), base)
    assert not Path(base, "gold", "fact_observation").exists()
    assert pipeline.Store(spark, base).read("gold", "dq_report").where("violations > 0 AND blocking").count() == 1


def test_named_tables_can_be_rerun(spark):
    """The 'catalog.schema' mode used on Databricks, including overwriting existing tables."""
    spark.sql("CREATE SCHEMA IF NOT EXISTS euecom")
    for _ in range(2):
        pipeline.run(spark, str((DATA / "eurostat").resolve()), "spark_catalog.euecom")
    assert spark.table("spark_catalog.euecom.gold_fact_observation").count() == 2395
