"""Pure-Python parsing of Eurostat TSV cells and rows.

The Spark silver step does the same thing with Spark functions; the Spark test
checks that both give identical results, so the rules live in one place.
"""
import re

_CELL = re.compile(r"^\s*(-?\d+(?:\.\d+)?)\s*([a-z]*)\s*$")


def parse_cell(cell):
    """'9.55 b' -> (9.55, 'b'); ': u' -> (None, 'u'); ':' -> (None, None)."""
    text = cell.strip()
    m = _CELL.match(text)
    if m:
        return float(m.group(1)), (m.group(2) or None)
    if text.startswith(":"):
        return None, (text[1:].strip() or None)
    raise ValueError(f"unreadable cell: {cell!r}")


def parse_header(header):
    """Return (dimension names, year list) from the first TSV line."""
    parts = header.rstrip("\n").split("\t")
    dims = [d.split("\\")[0] for d in parts[0].split(",")]
    return dims, [p.strip() for p in parts[1:]]


def parse_line(dims, years, line):
    """One data line -> one record per year (missing values kept as None)."""
    parts = line.rstrip("\n").split("\t")
    keys = parts[0].split(",")
    if len(keys) != len(dims) or len(parts) - 1 != len(years):
        raise ValueError(f"row shape does not match header: {line[:60]!r}")
    out = []
    for year, cell in zip(years, parts[1:]):
        value, flag = parse_cell(cell)
        rec = dict(zip(dims, keys))
        rec.update(year=int(year), value=value, flag=flag)
        out.append(rec)
    return out
