"""Regressions for the road graph: each of these broke a real map once."""

import numpy as np
import shapely
import shapely.geometry as sg

from mapgen.citymap.fill import _cut
from mapgen.citymap.roads import demote_stubs, planarize, trim_ends


def _line(*p):
    return np.array(p, float)


def test_crossing_roads_of_different_class_share_a_junction():
    net = planarize(
        [_line((-100, 0), (100, 0)), _line((0, -100), (0, 100))],
        ["primary", "tertiary"],
    )
    assert sorted(net.cls) == ["primary", "primary", "tertiary", "tertiary"]
    assert len(net.nodes) == 5


def test_class_change_stays_a_node_and_same_class_merges():
    parts = [_line((0, 0), (100, 0)), _line((100, 0), (200, 0))]
    assert len(planarize(parts, ["motorway", "primary"]).lines) == 2
    assert len(planarize(parts, ["primary", "primary"]).lines) == 1


def test_lines_emptied_by_rounding_are_dropped():
    net = planarize(
        [_line((0, 0), (100, 0)), _line((50, 0), (50, 0)), _line((5, 5), (5.01, 5))],
        ["primary", "primary", "primary"],
        snap=2.0,
    )
    assert len(net.lines) == 1


def test_overlap_takes_the_higher_class():
    x = _line((0, 0), (100, 0))
    net = planarize([x, x], ["tertiary", "motorway"])
    assert net.cls == ["motorway"]


def test_trim_shortens_only_dead_ends():
    net = planarize(
        [_line((0, 0), (5000, 0)), _line((0, 0), (0, 5000)), _line((0, 0), (-9, -9))],
        ["motorway", "primary", "primary"],
    )
    out = trim_ends(net, "motorway", 1000)
    length = {
        k: shapely.linestrings(x).length
        for x, k in zip(out.lines, out.cls, strict=False)
    }
    assert abs(length["motorway"] - 4000) < 1


def test_cut_balances_real_pieces_not_the_infinite_line():
    # an L: a chord on the median line near the notch is short but slices off a corner
    ell = sg.Polygon([(0, 0), (900, 0), (900, 150), (150, 150), (150, 900), (0, 900)])
    rng = np.random.default_rng(1)
    p = rng.uniform(0, 900, (4000, 2))
    p = p[shapely.contains_xy(ell, p[:, 0], p[:, 1])]
    g = _cut(ell, p)
    assert g is not None
    parts = shapely.get_parts(ell.difference(g.buffer(0.5, cap_style="square")))
    share = max(shapely.contains_xy(q, p[:, 0], p[:, 1]).mean() for q in parts)
    assert share < 0.8


def test_short_motorway_stub_takes_the_class_of_its_road():
    net = planarize(
        [
            _line((-5000, 0), (5000, 0)),
            _line((0, 0), (0, 90)),
            _line((0, 90), (0, 3000)),
        ],
        ["motorway", "motorway", "primary"],
    )
    out = demote_stubs(net, "motorway")
    assert out.cls.count("motorway") == 2
    assert out.cls.count("primary") == 2
