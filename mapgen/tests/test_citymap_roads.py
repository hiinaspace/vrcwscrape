"""Regressions for the road graph: each of these broke a real map once."""

from types import SimpleNamespace

import numpy as np
import shapely
import shapely.geometry as sg

from mapgen.citymap.fill import (
    ROOM_M2,
    TINY_M2,
    UNIT,
    _cut,
    _lots,
    _pieces,
    fill,
    spare_lots,
)
from mapgen.citymap.roads import (
    bad_ends,
    build_net,
    collapse_short,
    corners,
    demote_stubs,
    meander,
    open_triangles,
    planarize,
    round_corners,
    settle_ends,
    square_ends,
    tie_loose_ends,
    trim_ends,
)
from mapgen.citymap.settle import gaps, settle
from mapgen.citymap.shapes import triangular
from mapgen.citymap.terrain import Terrain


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


def _flat(size=4000.0, cell=50.0, fine=None):
    n = int(size / cell)
    f = np.full((n, n), 1e-6) if fine is None else fine
    land = np.ones((n, n), bool)
    return Terrain(
        np.zeros(2), cell, f, f, land, sg.MultiPolygon([sg.box(0, 0, size, size)])
    )


def test_an_empty_cell_beside_a_town_gets_no_town_streets():
    """The blurred density of the town next door once filled it with long strips."""
    fine = np.full((80, 80), 1e-6)
    fine[:, :40] = 4e-4  # worlds per m2: hundreds leak into the cell below
    rng = np.random.default_rng(0)
    xy = rng.uniform((1500, 1000), (2900, 1900), (16, 2))
    res = fill(
        _flat(fine=fine),
        [sg.box(1500, 1000, 2900, 1900)],
        xy,
        np.ones(16),
        workers=1,
    )
    assert len(res[0]["districts"]) <= 4
    assert sorted(q["row"] for q in res[0]["lots"] if q["row"] >= 0) == list(range(16))


def test_a_cut_beside_an_existing_road_is_refused():
    cell = sg.box(0, 0, 1000, 300)
    assert _pieces(cell, sg.LineString([(0, 15), (1000, 15)])) is None
    assert _pieces(cell, sg.LineString([(500, 0), (500, 300)])) is not None


def test_minor_diagonal_that_makes_two_triangles_goes():
    box = [(0, 0), (800, 0), (800, 800), (0, 800), (0, 0)]
    sides = [_line(a, b) for a, b in zip(box, box[1:], strict=False)]
    arms = [_line((-300, 0), (0, 0)), _line((800, 800), (1100, 800))]
    net = planarize(
        [*sides, *arms, _line((0, 0), (800, 800))],
        ["primary"] * 6 + ["tertiary"],
    )
    out = open_triangles(net)
    assert "tertiary" not in out.cls
    assert "primary" in out.cls


def test_sharp_minor_road_is_turned_to_meet_the_main_road():
    a = np.radians(25)
    net = planarize(
        [
            _line((-900, 0), (0, 0)),
            _line((0, 0), (900, 0)),
            _line((0, 0), (0, -600)),
            _line((0, 0), (900 * np.cos(a), 900 * np.sin(a))),
        ],
        ["primary", "primary", "secondary", "tertiary"],
    )
    out = square_ends(net)
    i = out.cls.index("tertiary")
    foot = out.lines[i][np.argmin(np.abs(out.lines[i][:, 1]))]
    assert foot[0] > 60 and abs(foot[1]) < 3


def test_street_ending_short_of_a_road_is_joined_and_a_lone_piece_dropped():
    net = build_net(
        [
            _line((0, 0), (500, 0)),
            _line((250, 20), (250, 300)),
            _line((2000, 2000), (2300, 2000)),
        ],
        ["primary", "tertiary", "tertiary"],
    )
    out = tie_loose_ends(net)
    assert max(np.ravel(out.lines[0])) < 1000
    assert any(np.allclose(p, (250, 0), atol=2) for p in out.nodes)
    assert all(x.max() < 1000 for x in out.lines)


def test_meander_keeps_junctions_joined():
    net = planarize(
        [_line((600, 2000), (3400, 2000)), _line((2000, 600), (2000, 3400))],
        ["primary", "tertiary"],
    )
    out = meander(net, _flat())
    assert len(out.nodes) == len(net.nodes)
    assert max(np.ptp(x, axis=0).min() for x in out.lines) > 5
    joint = [n for n in range(5) if sum(n in e for e in out.ends) == 4]
    assert len(joint) == 1


def test_triangles_are_told_from_blocks():
    tri = sg.Polygon([(0, 0), (400, 0), (0, 400)])
    assert triangular([tri, sg.box(0, 0, 400, 200)]).tolist() == [True, False]


def test_spare_lots_are_laid_beside_worlds_and_nobody_loses_a_home():
    rng = np.random.default_rng(0)
    xy = rng.uniform((1000, 1000), (1400, 1300), (60, 2))
    res = fill(
        _flat(),
        [sg.box(950, 950, 1450, 1350)],
        xy,
        np.ones(60),
        workers=1,
        spare=np.array([18]),
    )
    rows = [q["row"] for q in res[0]["lots"] if q["kind"] == "lot"]
    assert sorted(rows) == list(range(60))
    vacant = [q for q in res[0]["lots"] if q["kind"] == "vacant"]
    assert 14 <= len(vacant) <= 18 and all(q["row"] == -1 for q in vacant)


def test_spare_lots_go_mostly_where_the_map_grows():
    per = spare_lots(np.array([1000, 1000]), np.array([90, 10]))
    assert per.sum() == 600 and per[0] > 4 * per[1]


def test_newcomers_take_the_nearest_free_lot_then_share():
    want = np.array([(0.0, 0.0)] * 4 + [(1000.0, 0.0)])
    lots = np.array([(100.0, 0.0), (20.0, 0.0), (400.0, 0.0)])
    took = settle(want, np.zeros(5, int), lots, reach=150.0)
    assert took.tolist() == [1, 0, -1, -1, -1]
    assert settle(want, np.zeros(5, int), np.empty((0, 2))).tolist() == [-1] * 5


def test_neighbours_share_when_a_block_is_too_small():
    rng = np.random.default_rng(1)
    block = shapely.box(0, 0, 4, 2)  # 100 by 50 m
    pts = np.c_[rng.uniform(0, 100, 200), rng.uniform(0, 50, 200), np.arange(200)]
    pts = np.c_[pts, rng.integers(0, 99, 200)]
    ghosts = np.c_[pts[:20, :2], -1.0 - np.arange(20), np.zeros(20)]
    lots = _lots(block, 0, np.vstack([pts, ghosts]), 0.0, 0.0)
    rows = [int(q.world_id) for q in lots if q.world_id]
    assert sorted(rows) == list(range(200))  # everyone once, no vacant lots
    size = {q.lot.wkb: q.lot.area * UNIT**2 for q in lots if q.world_id}
    assert len(size) <= 5000 / ROOM_M2
    assert np.mean(np.array(list(size.values())) < TINY_M2) <= 0.05


def test_a_roomy_block_shares_nothing():
    pts = np.array([[20.0, 20, 0, 5], [60, 25, 1, 5], [90, 30, 2, 5]])
    lots = _lots(shapely.box(0, 0, 4, 2), 0, pts, 0.0, 0.0)
    assert len({q.lot.wkb for q in lots if q.world_id}) == 3


def test_gaps_are_beside_the_house_along_the_street():
    block = shapely.box(0, 0, 200, 200)
    lots = np.array([shapely.box(0, 0, 60, 100), shapely.box(60, 0, 78, 100)], object)
    pads = np.array([shapely.box(25, 4, 36, 16), shapely.box(63, 4, 74, 16)], object)
    new, on = gaps(pads, lots, np.array([block], object))
    assert len(new) >= 2 and set(on) == {0}  # the narrow lot has no room
    for g in new:
        assert lots[0].contains(g) and g.distance(pads[0]) >= 4.9
        assert g.bounds[1] == 4  # same distance from the street
