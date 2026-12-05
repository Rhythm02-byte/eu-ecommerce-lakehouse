"""Needs PySpark and Java; skipped where they are missing (runs in CI)."""
import shutil

import pytest

pyspark = pytest.importorskip("pyspark")
if shutil.which("java") is None:
    pytest.skip("Java not installed", allow_module_level=True)

from pyspark.sql import SparkSession  # noqa: E402

from lakehouse import pipeline  # noqa: E402
from lakehouse.parse import parse_header, parse_line  # noqa: E402

SAMPLE = "tests/data/sample_ib20.tsv"


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    yield s
    s.stop()


def test_silver_matches_pure_python_parser(spark, tmp_path):
    b, s = str(tmp_path / "b"), str(tmp_path / "s")
    pipeline.bronze(spark, SAMPLE, b, fmt="parquet")
    got = pipeline.silver(spark, b, s, "sample", fmt="parquet").collect()
    lines = open(SAMPLE).read().splitlines()
    dims, years = parse_header(lines[0])
    want = [r for ln in lines[1:] for r in parse_line(dims, years, ln)]
    key = lambda r: (r["geo"], r["year"])
    assert [(r["geo"], r["year"], r["value"], r["flag"]) for r in sorted(got, key=key)] == \
           [(r["geo"], r["year"], r["value"], r["flag"]) for r in sorted(want, key=key)]


def test_quality_checks_pass_on_sample_and_catch_bad_data(spark, tmp_path):
    b, s = str(tmp_path / "b"), str(tmp_path / "s")
    pipeline.bronze(spark, SAMPLE, b, fmt="parquet")
    df = pipeline.silver(spark, b, s, "sample", fmt="parquet")
    res = pipeline.quality_checks(df)
    assert all(res[k] == 0 for k in pipeline.BLOCKING)
    bad = df.limit(1).withColumn("value", df.value * 0 + 150)
    assert pipeline.quality_checks(bad)["pct_out_of_range"] == 1


def test_gold_kpi_gap(spark, tmp_path):
    b, s, g = (str(tmp_path / x) for x in "bsg")
    codes = tmp_path / "codes.tsv"
    codes.write_text("DE\tGermany\nEU27_2020\tEuropean Union - 27 countries (from 2020)\n")
    pipeline.bronze(spark, SAMPLE, b, fmt="parquet")
    pipeline.silver(spark, b, s, "sample", fmt="parquet")
    pipeline.gold(spark, [s], str(codes), g, fmt="parquet")
    kpi = {r["year"]: r["gap_pp"] for r in spark.read.parquet(f"{g}/kpi_germany_vs_eu").collect()}
    assert kpi == {2020: -5.66, 2021: -7.07, 2022: -3.45}
