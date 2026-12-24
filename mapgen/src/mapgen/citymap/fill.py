"""Streets, districts and lots inside the cells of the regional road graph.

Each cell is independent, so this is a plain process pool over cells. The Chen generator
works in units of ``UNIT`` metres, as it did for the July maps.
"""

from __future__ import annotations

import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import replace

import numpy as np
import polars as pl
import shapely
import shapely.affinity as sa
import shapely.geometry as sg
from shapely.strtree import STRtree

from mapgen import r1_lots
from mapgen.chen_field import RasterDensityField
from mapgen.chen_generate import (
    BoundarySpec,
    StreetConfig,
    generate_layout_for_boundary,
)
from mapgen.r1_seam import REGIONAL_SPLIT_WEIGHTS

from .roads import Net, planarize, prune_dangles, tie_loose_ends
from .shapes import thin_blocks, triangular
from .terrain import Terrain

UNIT = 25.0
HALF_WIDTH_M = {"motorway": 30.0, "primary": 10.0, "secondary": 8.0, "tertiary": 6.0}


def cells(t: Terrain, net: Net) -> list[sg.Polygon]:
    """Faces of the road graph and the coast, minus the road surface itself."""
    lines = [sg.LineString(x) for x in net.lines]
    coast = [r for p in t.land.geoms for r in (p.exterior, *p.interiors)]
    noded = shapely.node(
        shapely.multilinestrings([sg.LineString(g.coords) for g in lines + coast])
    )
    faces = shapely.get_parts(shapely.polygonize([noded]))
    inside = shapely.contains(t.land, shapely.point_on_surface(faces))
    road = shapely.union_all(
        [
            g.buffer(HALF_WIDTH_M[c], cap_style="flat")
            for g, c in zip(lines, net.cls, strict=True)
        ]
    )
    shapely.prepare(road)
    out = []
    for f in faces[inside]:
        for p in shapely.get_parts(shapely.make_valid(f.difference(road))):
            if p.geom_type == "Polygon" and p.area > 1500:
                out.append(sg.Polygon(p.exterior).simplify(2.0))
    return out


def _square_to_sides(poly: sg.Polygon, n: int = 5) -> list[float]:
    """Directions along the cell's longest sides: a street built on them meets at least
    one road squarely."""
    x = shapely.get_coordinates(poly.exterior.simplify(12))
    v = np.diff(x, axis=0)
    o = np.argsort(-np.hypot(*v.T))[:n]
    out: list[float] = []
    for a in np.arctan2(v[o, 1], v[o, 0]) % np.pi:
        for b in (a, (a + np.pi / 2) % np.pi):
            if all(abs((b - c + np.pi / 2) % np.pi - np.pi / 2) > 0.07 for c in out):
                out.append(float(b))
    return out


NARROW_M = 45.0


def _pieces(poly: sg.Polygon, g: sg.LineString) -> tuple[list[sg.Polygon], int] | None:
    """What a street leaves on its two sides and how many of those are triangles; None
    if one is a sliver."""
    ps = shapely.get_parts(poly.difference(g.buffer(6.0, cap_style="square")))
    ps = [p for p in ps if p.area > 200]
    if len(ps) < 2 or any(2 * p.area / p.length < NARROW_M / 2 for p in ps):
        return None
    was = int(triangular([poly])[0])
    return ps, max(int(triangular(ps).sum()) - was, 0)


def _cut(poly: sg.Polygon, pts: np.ndarray) -> sg.LineString | None:
    """The cross street that best halves the worlds of a cell: short, balanced,
    square to its ends.

    Balance is measured on the real pieces: in a bent cell a chord on the median line
    may
    only slice off a corner.
    """
    if len(pts) > 500:
        pts = pts[:: len(pts) // 500 + 1]
    c = shapely.get_coordinates(poly.minimum_rotated_rectangle)
    e = np.diff(c[:3], axis=0)
    long = e[np.argmax(np.hypot(*e.T))]
    base = np.arctan2(long[1], long[0])
    ring = poly.exterior
    cand = []
    for a in [base, *_square_to_sides(poly), *(base + np.radians([-15, 15, -30, 30]))]:
        u = np.array([np.cos(a), np.sin(a)])
        v = np.array([-u[1], u[0]])
        for q in np.quantile(pts @ u, [0.5, 0.42, 0.58, 0.34, 0.66, 0.2, 0.8]):
            o = u * q + v * np.median(pts @ v)
            for g in shapely.get_parts(
                sg.LineString([o - 1e5 * v, o + 1e5 * v]).intersection(poly)
            ):
                if g.geom_type != "LineString" or g.length < 20:
                    continue
                skew = _skew(ring, g, v)
                cand.append((g.length * (1 + 3.0 * skew), g))
    cand.sort(key=lambda z: z[0])
    best, line = np.inf, None
    for cost, g in cand:
        if cost >= best:
            break
        left = _pieces(poly, g)
        if left is None:
            continue
        parts, tri = left
        share = max(shapely.contains_xy(q, pts[:, 0], pts[:, 1]).mean() for q in parts)
        bal = 1 - share
        if bal < 0.12:
            continue
        cost *= (1 + 2.5 * (0.5 - min(bal, 0.5))) * (1 + 0.8 * tri)
        if cost < best:
            best, line = cost, g
    return line


def _samples(poly: sg.Polygon, n: int = 900) -> np.ndarray:
    """Points spread evenly over a polygon."""
    x0, y0, x1, y1 = poly.bounds
    step = np.sqrt(poly.area / n)
    gx, gy = np.meshgrid(np.arange(x0, x1, step), np.arange(y0, y1, step))
    p = np.c_[gx.ravel(), gy.ravel()]
    return p[shapely.contains_xy(poly, p[:, 0], p[:, 1])]


def _skew(ring: sg.LinearRing, g: sg.LineString, v: np.ndarray) -> float:
    """How far from square a street meets the edge at its two ends; sharp ends cost
    much more."""
    skew = 0.0
    for x in g.coords:
        r = ring.project(sg.Point(x))
        a, b = (
            ring.interpolate(max(r - 8, 0)),
            ring.interpolate(min(r + 8, ring.length)),
        )
        w = np.array([b.x - a.x, b.y - a.y])
        s = abs(w @ v) / (np.hypot(*w) + 1e-9)
        skew += s + 3.0 * (s > 0.72)  # sharper than about 45 degrees: a last resort
    return skew


def _peel(poly: sg.Polygon, pts: np.ndarray) -> sg.LineString | None:
    """The street along the edge of town in a cell that is part town, part countryside.

    Without it the block splitter halves such a cell by worlds over and over, and every
    cut runs the length of the empty part: a bundle of parallel streets.
    """
    land = _samples(poly)
    if len(land) < 50:
        return None
    if len(pts) > 600:
        pts = pts[:: len(pts) // 600 + 1]
    size = np.sqrt(poly.area)
    cand = []
    for a in _square_to_sides(poly, 8):
        u = np.array([np.cos(a), np.sin(a)])
        v = np.array([-u[1], u[0]])
        pl_, pw = land @ u, pts @ u
        for q in np.quantile(pl_, np.linspace(0.06, 0.94, 23)):
            gain = abs((pw < q).mean() - (pl_ < q).mean())
            if gain < 0.3:
                continue
            o = u * q
            for g in shapely.get_parts(
                sg.LineString([o - 1e6 * v, o + 1e6 * v]).intersection(poly)
            ):
                if g.geom_type == "LineString" and g.length > 20:
                    skew = _skew(poly.exterior, g, v)
                    cand.append((gain - 0.25 * g.length / size - 0.2 * skew, g))
    cand.sort(key=lambda z: -z[0])
    ranked = []
    for s, g in cand[:40]:
        left = _pieces(poly, g)
        if left is not None:
            ranked.append((s - 0.2 * left[1], left[0], g))
    ranked.sort(key=lambda z: -z[0])
    for _, parts, g in ranked:  # the half-plane is a guess in a bent cell: check it
        if any(
            shapely.contains_xy(p, pts[:, 0], pts[:, 1]).mean() - p.area / poly.area
            > 0.3
            for p in parts
        ):
            return g
    return None


def _meet(p: np.ndarray, u: np.ndarray, roads: list, reach: float = 45.0) -> np.ndarray:
    """Carry the end of a street on to the centre line it runs into; end at a shore."""
    ray = sg.LineString([p - 1.0 * u, p + reach * u])
    hits = [
        shapely.get_coordinates(r.intersection(ray)) for r in roads if r.intersects(ray)
    ]
    if not hits:
        return p + 3 * u  # touch the shore, or the block stays open
    h = np.vstack(hits)
    h = h[np.argmin((h - p) @ u)]
    return h + 1.0 * u  # overshoot a little so that noding always finds the crossing


def _unwieldy(c: sg.Polygon) -> bool:
    """Shapes whose streets would run side by side for a long way: bent cells, narrow
    ones, and populated ones over 60 ha."""
    q = shapely.get_coordinates(c.minimum_rotated_rectangle)
    e = np.hypot(*np.diff(q[:3], axis=0).T)
    bent = c.area > 120000 and c.area < 0.7 * c.convex_hull.area
    narrow = max(e) > 5 * min(e) and max(e) > 400
    return bool(bent or narrow or c.area > 600000)


def subdivide(t: Terrain, net: Net, xy: np.ndarray, most: int = 420) -> Net:
    """Add cross streets until no cell holds more than ``most`` worlds.

    Dead ends do not close a face, so arterials alone can leave cells of ten thousand
    worlds.
    Every cut ends on the cell's edge, so it always closes and meets the road as a T.
    """
    cs = cells(t, net)
    near = STRtree(cs).query_nearest(shapely.points(xy), all_matches=False)
    who = np.zeros(len(xy), int)
    who[near[0]] = near[1]
    order = np.argsort(who, kind="stable")
    at = np.searchsorted(who[order], np.arange(len(cs) + 1))
    tree = STRtree([sg.LineString(x) for x in net.lines])
    todo = [(c, xy[order[at[i] : at[i + 1]]]) for i, c in enumerate(cs)]
    new = []
    while todo:
        c, p = todo.pop()
        g = _peel(c, p) if len(p) > 30 and c.area > 120000 else None
        if g is None and len(p) > 12 and _unwieldy(c):
            g = _cut(c, _samples(c))
        if g is None and len(p) > most and c.area >= 40000:
            g = _cut(c, p)
        if g is None:
            continue
        a, b = (np.array(x) for x in g.coords)
        w = HALF_WIDTH_M["tertiary"]
        parts = [
            q
            for q in shapely.get_parts(c.difference(g.buffer(w, cap_style="square")))
            if q.area > 1500
        ]
        if len(parts) < 2:
            continue
        u = (b - a) / np.hypot(*(b - a))
        roads = tree.geometries[tree.query(g.buffer(60))].tolist() + [
            sg.LineString(x) for x in new
        ]
        new.append(np.array([_meet(a, -u, roads), _meet(b, u, roads)]))
        k = np.argmin([shapely.distance(q, shapely.points(p)) for q in parts], axis=0)
        todo += [(q, p[k == i]) for i, q in enumerate(parts)]
    out = planarize(net.lines + new, net.cls + ["tertiary"] * len(new), snap=2.0)
    return prune_dangles(tie_loose_ends(out), 60.0)


def _modest(pad: sg.Polygon, side: float = 60.0) -> sg.Polygon:
    """Cap a building's size: one lone world in a huge block used to get all of it."""
    side /= UNIT
    if pad.area <= side**2:
        return pad
    p = pad.representative_point()
    box = sg.box(p.x - side / 3, p.y - side / 3, p.x + side / 3, p.y + side / 3)
    cut = [q for q in shapely.get_parts(pad.intersection(box)) if q.area > 0]
    return max(cut, key=lambda q: q.area)


def _streets(poly, field, mass) -> tuple[list[sg.Polygon], str | None]:
    err = None
    for seed in (7, 11):
        try:
            g = generate_layout_for_boundary(
                BoundarySpec("cell", poly),
                min_parcel_area=min(8.0, poly.area / 12),
                seed=seed,
                split_weights=REGIONAL_SPLIT_WEIGHTS,
                density_field=field,
                max_parcel_mass=mass,
                street_config=StreetConfig(avoid_cul_de_sacs=True),
            )
            return [p.geom for p in g.layout.mesh.parcels.values()], None
        # a failed cell stays one district and is counted
        except Exception as e:  # noqa: BLE001
            err = f"{type(e).__name__}: {e}"
    return [poly], err


ROOM_M2 = 120.0  # ground a building needs, on average over its block
TINY_M2 = 45.0  # a lot smaller than this cannot be drawn as a house


def households(xy: np.ndarray, k: int) -> np.ndarray:
    """Split points into ``k`` groups of neighbours, as even in size as they can be."""
    out = np.zeros(len(xy), int)
    todo, done = [(np.arange(len(xy)), min(k, len(xy)))], 0
    while todo:
        m, n = todo.pop()
        if n <= 1:
            out[m] = done
            done += 1
            continue
        axis = np.argmax(np.ptp(xy[m], axis=0))
        m = m[np.argsort(xy[m, axis], kind="stable")]
        cut = round(len(m) * (n // 2) / n)
        todo += [(m[:cut], n // 2), (m[cut:], n - n // 2)]
    return out


def _lots(block, d: int, pts: np.ndarray, ox: float, oy: float) -> list:
    """Lots of one block. Where it cannot give every world a lot of a sensible size,
    neighbours share a building; vacant lots are the first to go."""
    room = max(int(block.area * UNIT**2 / ROOM_M2), 1)
    real, ghost = pts[pts[:, 2] >= 0], pts[pts[:, 2] < 0]
    if not len(real):
        return []
    for _ in range(5):
        k = min(room, len(real))
        who = households(real[:, :2], k)
        # the most visited world of a building stands for it
        o = np.lexsort((-real[:, 3], who))
        lead = real[o[np.r_[True, np.diff(who[o]) > 0]]]
        p = np.vstack([lead, ghost[: room - k]])
        f = pl.DataFrame(
            {
                "world_id": [str(int(v)) for v in p[:, 2]],
                "x": (p[:, 0] - ox) / UNIT,
                "y": (p[:, 1] - oy) / UNIT,
                "visits": p[:, 3].astype(int),
                "assigned": ["direct"] * len(p),
            }
        )
        lots = r1_lots.build_lots(block, d, f, meters_per_unit=UNIT)
        size = [q.lot.area * UNIT**2 for q in lots if q.world_id]
        tiny = sum(v < TINY_M2 for v in size)
        if room == 1 or tiny <= 0.03 * len(size):
            break
        room = max(int(0.75 * min(room, len(p))), 1)
    home = {int(q.world_id): q for q in lots if q.world_id}
    for i, r in enumerate(lead[:, 2]):
        q = home.get(int(r))
        if q is not None:
            rest = real[who == i, 2]
            lots += [replace(q, world_id=str(int(v))) for v in rest if v != r]
    return lots


def _fill_cell(job) -> dict:
    i, cell, ox, oy, dens, x0, y0, dc, pts, mass = job
    t0 = time.time()
    poly = sa.scale(sa.translate(cell, -ox, -oy), 1 / UNIT, 1 / UNIT, origin=(0, 0))
    field = RasterDensityField(
        density=dens, x0=(x0 - ox) / UNIT, y0=(y0 - oy) / UNIT, cell=dc / UNIT
    )
    out = {"i": i, "streets": [], "districts": [poly], "lots": [], "err": None}
    best = None
    # fewer streets when the first try leaves thin blocks
    for m in (mass, 1.8 * mass, 3.2 * mass):
        if len(pts) <= 1.6 * m:
            break
        ds, out["err"] = _streets(poly, field, m)
        thin = int(thin_blocks(np.array([sa.scale(g, UNIT, UNIT) for g in ds])).sum())
        if out["err"] is None and (best is None or thin < best[0]):
            best = (thin, ds)
        if best and best[0] == 0:
            break
    # a small cell that only splits into strips stays one block
    if best and (best[0] == 0 or best[0] < 0.3 * len(best[1])):
        out["districts"] = best[1]
    if best:
        out["err"] = None
    ds = out["districts"]
    if len(pts):
        P = shapely.points((pts[:, 0] - ox) / UNIT, (pts[:, 1] - oy) / UNIT)
        near = STRtree(ds).query_nearest(P, all_matches=False)
        who = np.zeros(len(pts), int)
        who[near[0]] = near[1]
        for d, dp in enumerate(ds):
            m = np.flatnonzero(who == d)
            if not len(m):
                continue
            try:
                out["lots"] += _lots(dp, d, pts[m], ox, oy)
            except Exception as e:  # noqa: BLE001
                out["err"] = f"lots {type(e).__name__}: {e}"

    def back(g):
        return sa.translate(sa.scale(g, UNIT, UNIT, origin=(0, 0)), ox, oy)

    out["districts"] = [back(g) for g in ds]
    out["lots"] = [
        dict(
            row=max(int(q.world_id), -1) if q.world_id else -1,
            lot=back(q.lot),
            pad=back(_modest(q.footprint) if q.kind == "lot" else q.footprint),
            kind="vacant" if q.world_id and int(q.world_id) < 0 else q.kind,
        )
        for q in out["lots"]
    ]
    out["s"] = time.time() - t0
    return out


def fill(
    t: Terrain,
    cs: list[sg.Polygon],
    xy: np.ndarray,
    visits: np.ndarray,
    *,
    mass: float = 18.0,
    workers: int = 8,
    known: dict | None = None,
    spare: np.ndarray | None = None,
):
    """Run every cell; worlds outside all cells join the nearest one.

    ``known`` maps ``cell_key`` to a finished result, which is used as it is.
    ``spare`` is how many vacant lots to lay out in each cell, beside its worlds, so
    that later worlds find room without moving anyone.
    """
    tree = STRtree(cs)
    near = tree.query_nearest(shapely.points(xy), all_matches=False)
    who = np.zeros(len(xy), int)
    who[near[0]] = near[1]
    order = np.argsort(who, kind="stable")
    cut = np.searchsorted(who[order], np.arange(len(cs) + 1))
    jobs = []
    for i, c in enumerate(cs):
        m = order[cut[i] : cut[i + 1]]
        b = c.bounds
        lo = np.maximum(((np.array(b[:2]) - t.origin) / t.cell).astype(int) - 1, 0)
        hi = ((np.array(b[2:]) - t.origin) / t.cell).astype(int) + 3
        # per-unit^2 density on a finer grid, so small cells still get a usable mass
        d = (
            np.kron(t.fine[lo[1] : hi[1], lo[0] : hi[0]], np.ones((3, 3), np.float32))
            * UNIT**2
        )
        x0, y0 = t.origin + (lo - 0.5) * t.cell
        # the blur leaks the town next door into an empty cell: keep the shape of the
        # density, but make it add up to the worlds that are really here
        gy, gx = np.mgrid[: d.shape[0], : d.shape[1]]
        h = t.cell / 3
        inside = shapely.contains_xy(c, x0 + (gx + 0.5) * h, y0 + (gy + 0.5) * h)
        pts = np.c_[xy[m], m, visits[m]]
        extra = int(spare[i]) if spare is not None and len(m) else 0
        if extra:
            rng = np.random.default_rng(int(m[0]))
            at = xy[rng.choice(m, extra)] + rng.normal(0, 15, (extra, 2))
            at = at[shapely.contains_xy(c, at[:, 0], at[:, 1])]
            ghosts = np.c_[at, -1 - np.arange(len(at)), np.zeros(len(at))]
            pts = np.vstack([pts, ghosts])
        total = d[inside].sum() * (h / UNIT) ** 2
        if total > 0:
            d = d * np.float32(len(pts) / total)
        # countryside gets smaller blocks, or its few streets lie far from most worlds
        sparse = len(m) / (c.area / 1e6) < 250
        per = min(mass, 8.0) if sparse else mass
        jobs.append((i, c, b[0], b[1], d, x0, y0, t.cell / 3, pts, per))
    keys = {j[0]: cell_key(j[1], j[8][j[8][:, 2] >= 0, 2]) for j in jobs}
    kept = [{**known[k], "i": i} for i, k in keys.items() if known and k in known]
    have = {r["i"] for r in kept}
    jobs = [j for j in jobs if j[0] not in have]
    jobs.sort(key=lambda j: -len(j[8]))
    with ProcessPoolExecutor(workers) as ex:
        return kept + list(ex.map(_fill_cell, jobs, chunksize=1))


def spare_lots(have: np.ndarray, recent: np.ndarray, share: float = 0.3) -> np.ndarray:
    """Vacant lots per cell: a sixth of them everywhere by size, the rest where worlds
    arrived in the last year. The year-long replay favoured this split."""
    grow = recent / max(recent.sum(), 1) * have.sum()
    return np.round(share * (have / 6 + grow * 5 / 6)).astype(int)


def cell_key(cell: sg.Polygon, rows: np.ndarray) -> tuple[bytes, bytes]:
    """The same outline holding the same worlds fills the same way."""
    return (
        shapely.to_wkb(shapely.normalize(shapely.set_precision(cell, 0.01))),
        np.sort(np.asarray(rows, np.int64)).tobytes(),
    )
