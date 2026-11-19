"""Result comparison rules for single-node vs. cluster runs.

Three modes:

  multiset         the result does not depend on row order: compare as multisets, floats with a tolerance
  ordered          the query has a total ORDER BY: compare row by row, floats with a tolerance
  order_dependent  the query contains order-dependent constructs (list/first/string_agg without ORDER BY, LIMIT
                   without a total order, ...): compare only the key columns and the exact columns, as multisets

Floating-point aggregates are order dependent in their last digits (sum(DOUBLE) differs between thread counts even
on one node), so floats never compare exactly.
"""

import math
from dataclasses import dataclass, field

REL_TOL = 1e-9
ABS_TOL = 1e-9


@dataclass
class Mode:
    kind: str = "multiset"  # multiset | ordered | order_dependent
    keys: list = field(default_factory=list)  # 0-based column indexes (order_dependent)
    exact: list = field(default_factory=list)  # 0-based column indexes (order_dependent)

    @staticmethod
    def parse(text):
        """'multiset' | 'ordered' | 'order_dependent keys=0,1 exact=3'"""
        parts = text.split()
        if not parts:
            return Mode()
        mode = Mode(parts[0])
        if mode.kind not in ("multiset", "ordered", "order_dependent"):
            raise ValueError(f"unknown comparison mode {mode.kind!r}")
        for p in parts[1:]:
            name, _, value = p.partition("=")
            cols = [int(x) for x in value.split(",") if x != ""]
            if name == "keys":
                mode.keys = cols
            elif name == "exact":
                mode.exact = cols
            else:
                raise ValueError(f"unknown comparison option {name!r}")
        if mode.kind == "order_dependent" and not (mode.keys or mode.exact):
            raise ValueError("order_dependent needs keys= and/or exact=")
        return mode


def _is_float(v):
    return isinstance(v, float)


def _close(a, b):
    if _is_float(a) or _is_float(b):
        if a is None or b is None:
            return a is b
        a, b = float(a), float(b)
        if math.isnan(a) or math.isnan(b):
            return math.isnan(a) and math.isnan(b)
        if math.isinf(a) or math.isinf(b):
            return a == b
        return math.isclose(a, b, rel_tol=REL_TOL, abs_tol=ABS_TOL)
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        return len(a) == len(b) and all(_close(x, y) for x, y in zip(a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_close(a[k], b[k]) for k in a)
    return a == b


def _sort_key(v):
    """A total order that is stable under small float differences, used to align the two multisets."""
    if v is None:
        return (0, "")
    if _is_float(v):
        if math.isnan(v):
            return (1, "nan")
        return (1, f"{v:.6e}")
    if isinstance(v, bool):
        return (2, str(v))
    if isinstance(v, (int,)):
        return (3, f"{v:+030d}")
    if isinstance(v, (list, tuple)):
        return (4, tuple(_sort_key(x) for x in v))
    if isinstance(v, dict):
        return (5, tuple((k, _sort_key(v[k])) for k in sorted(v)))
    return (6, str(v))


def _row_key(row):
    return tuple(_sort_key(v) for v in row)


@dataclass
class Outcome:
    ok: bool
    detail: str


def compare(expected, actual, mode=None):
    """expected / actual: lists of row tuples. Returns Outcome."""
    mode = mode or Mode()
    if mode.kind == "order_dependent":
        cols = mode.keys + mode.exact
        expected = [tuple(r[i] for i in cols) for r in expected]
        actual = [tuple(r[i] for i in cols) for r in actual]
    if len(expected) != len(actual):
        return Outcome(False, f"row count differs: expected {len(expected)}, got {len(actual)}")
    if mode.kind != "ordered":
        expected = sorted(expected, key=_row_key)
        actual = sorted(actual, key=_row_key)
    for i, (e, a) in enumerate(zip(expected, actual)):
        if len(e) != len(a):
            return Outcome(False, f"row {i}: column count differs: {len(e)} vs {len(a)}")
        for c, (x, y) in enumerate(zip(e, a)):
            if not _close(x, y):
                where = f"row {i}" if mode.kind == "ordered" else f"sorted row {i}"
                return Outcome(
                    False, f"{where}, column {c}: expected {x!r}, got {y!r}\n  expected row {e!r}\n  actual row   {a!r}"
                )
    return Outcome(True, f"{len(expected)} rows match ({mode.kind})")


if __name__ == "__main__":
    # Unit checks of the rules themselves
    m = Mode.parse
    assert compare([(1, 0.1 + 0.2)], [(1, 0.3)]).ok
    assert not compare([(1, 0.3)], [(1, 0.31)]).ok
    assert compare([(1, "a"), (2, "b")], [(2, "b"), (1, "a")]).ok
    assert not compare([(1, "a"), (2, "b")], [(2, "b"), (1, "a")], m("ordered")).ok
    assert not compare([(1,), (1,)], [(1,)]).ok
    assert not compare([(1,), (1,), (2,)], [(1,), (2,), (2,)]).ok
    assert compare([(1, [1, 2], 5)], [(1, [2, 1], 5)], m("order_dependent keys=0 exact=2")).ok
    assert not compare([(1, [1, 2], 5)], [(1, [2, 1], 6)], m("order_dependent keys=0 exact=2")).ok
    assert compare([(None, float("nan"))], [(None, float("nan"))]).ok
    assert not compare([(None,)], [(0,)]).ok
    assert compare([(57160563683.71401,)], [(57160563683.71412,)]).ok  # sum(DOUBLE) drift between thread counts
    print("compare.py: all rule checks passed")
