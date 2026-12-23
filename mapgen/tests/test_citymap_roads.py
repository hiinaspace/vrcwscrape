"""Regressions for the road graph: each of these broke a real map once."""

from types import SimpleNamespace

import numpy as np
import shapely
import shapely.geometry as sg

from mapgen.citymap.fill import _cut
from mapgen.citymap.roads import (
    bad_ends,
    build_net,
    collapse_short,
    corners,
    demote_stubs,
    planarize,
    round_corners,
    settle_ends,
    trim_ends,
)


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


def test_motorway_spur_to_nowhere_is_demoted_and_wet_stub_dropped():
    t = SimpleNamespace(land=sg.MultiPolygon([sg.box(-1000, -1000, 1000, 1000)]))
    net = build_net(
        [
            _line((-900, 0), (0, 0)),  # through motorway, west and east
            _line((0, 0), (900, 0)),
            _line((0, 0), (0, 500)),  # spur in two pieces that ends in a field
            _line((0, 500), (0, 800)),
            _line((-900, 0), (-900, 500)),  # main roads at both through ends
            _line((900, 0), (900, 500)),
            _line((900, 500), (1500, 500)),  # bridge that never lands
            _line((-900, 500), (-1015, 500)),  # street that just overshoots the shore
        ],
        ["motorway"] * 4 + ["primary"] * 4,
    )
    motor, wet = bad_ends(net, t)
    assert (len(motor), len(wet)) == (1, 1)
    out = settle_ends(net, t)
    assert bad_ends(out, t) == ([], [])
    assert out.cls.count("motorway") == 2 and len(out.lines) == 7


def test_two_spurs_into_one_interchange_do_not_eat_the_through_motorway():
    t = SimpleNamespace(land=sg.MultiPolygon([sg.box(-2000, -2000, 2000, 2000)]))
    net = build_net(
        [
            _line((0, 0), (900, 0)),  # the motorway proper leaves east
            _line((900, 0), (900, 500)),
            _line((0, 0), (0, 500)),  # two loose ends share its interchange
            _line((0, 0), (0, -500)),
        ],
        ["motorway", "primary", "motorway", "motorway"],
    )
    assert settle_ends(net, t).cls[0] == "motorway"


def test_round_corner_keeps_the_junction():
    net = build_net(
        [
            _line((-1000, 0), (-500, 0), (0, 0)),
            _line((0, 0), (0, 500), (0, 1000)),
            _line((0, 0), (300, -300), (600, -600)),
        ],
        ["primary", "primary", "tertiary"],
    )
    assert len(corners(net, 60)) == 1
    out = round_corners(net)
    assert corners(out, 60) == []
    assert len(out.nodes) == 4  # still one junction and three ends


def test_merging_junctions_keeps_short_roads_attached():
    net = build_net(
        [
            _line((0, 0), (60, 0)),  # merged away
            _line((0, 0), (0, 90), (0, 180)),  # short: both ends feel the shift
            _line((0, 0), (-900, 0)),
            _line((60, 0), (900, 0)),
            _line((60, 0), (60, -900)),
            _line((0, 180), (-900, 180)),
            _line((0, 180), (900, 180)),
        ],
        ["primary"] * 7,
    )
    out = collapse_short(net, 100.0)
    assert len(out.lines) == 6
    assert len(out.nodes) == len(net.nodes) - 1
