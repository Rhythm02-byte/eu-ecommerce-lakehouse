"""Cut the real Eurostat files down to a small test fixture, plus the PostgreSQL project's result to compare with.

Usage: python scripts/make_fixture.py [path to eu-ecommerce-market]
Keeps every line that feeds an indicator, and every 400th other line so the filters have something to reject.
"""
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from lakehouse.series import DATASETS, GEOS, SERIES  # noqa: E402

market = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT.parent / "eu-ecommerce-market"
out = ROOT / "tests" / "data" / "eurostat"
out.mkdir(parents=True, exist_ok=True)

for ds in DATASETS:
    filters = [s.filters for s in SERIES if s.dataset == ds]
    lines = (market / "data/raw" / f"{ds}.tsv").read_text().splitlines()
    dims = lines[0].split("\t")[0].split("\\")[0].split(",")
    kept = [lines[0]]
    for i, line in enumerate(lines[1:]):
        key = dict(zip(dims, line.split("\t")[0].split(",")))
        if any(all(key[d] == v for d, v in f.items()) for f in filters) or i % 400 == 0:
            kept.append(line)
    (out / f"{ds}.tsv").write_text("\n".join(kept) + "\n")

codes = (market / "data/raw/codelist_GEO.tsv").read_text().splitlines()
(out / "codelist_GEO.tsv").write_text("\n".join(c for c in codes if c.split("\t")[0] in GEOS + ["NO", "TR"]) + "\n")
shutil.copy(market / "powerbi/fact_observation.csv", ROOT / "tests/data/expected_fact_observation.csv")
shutil.copy(market / "results/01_germany_vs_eu.csv", ROOT / "tests/data/expected_germany_vs_eu.csv")
