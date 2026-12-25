import pytest
from lakehouse.parse import parse_cell, parse_header, parse_line


@pytest.mark.parametrize("cell,expected", [
    ("9.55 ", (9.55, None)),
    ("6.93 b", (6.93, "b")),
    ("16.51 u", (16.51, "u")),
    (": ", (None, None)),
    (": u", (None, "u")),
    (": @C", (None, "@C")),
    ("0", (0.0, None)),
])
def test_parse_cell(cell, expected):
    assert parse_cell(cell) == expected


def test_parse_cell_rejects_garbage():
    with pytest.raises(ValueError):
        parse_cell("n/a")


def test_header_and_line():
    lines = open("tests/data/sample_ib20.tsv").read().splitlines()
    dims, years = parse_header(lines[0])
    assert dims == ["freq", "ind_type", "indic_is", "unit", "geo"]
    assert years == ["2020", "2021", "2022"]
    recs = parse_line(dims, years, lines[3])  # DE
    assert [(r["year"], r["value"], r["flag"]) for r in recs] == [
        (2020, 9.34, None), (2021, 6.93, "b"), (2022, 9.55, None)]
    assert recs[0]["geo"] == "DE"


def test_line_shape_mismatch():
    dims, years = parse_header("a,b\t2020 \t2021 ")
    with pytest.raises(ValueError):
        parse_line(dims, years, "x,y\t1.0 ")
