"""Regional roads: motorways first, then arterials that conform to them.

Everything ends up in ONE planar graph, so a corridor can only be drawn once. Smoothness
comes from a single sparse solve that penalises bending along *strokes* (chains
continued
through junctions), rather than from smoothing each edge by itself.
"""

from __future__ import annotations

import heapq
from collections import defaultdict
from dataclasses import dataclass, field

import networkx as nx
import numpy as np
import scipy.sparse as sp
import scipy.sparse.linalg as spl
import shapely
import shapely.geometry as sg
from scipy import ndimage as ndi
from scipy.spatial import Delaunay, KDTree
from shapely.ops import substring
from shapely.prepared import prep
from skimage.graph import MCP_Geometric
from skimage.morphology import skeletonize

from .shapes import triangular
from .terrain import Terrain

CLASSES = ("motorway", "primary", "secondary", "tertiary")


@dataclass
class Net:
    """Planar road graph. ``lines[i]`` runs between nodes ``ends[i]``."""

    lines: list[np.ndarray]
    cls: list[str]
    ends: list[tuple[int, int]] = field(default_factory=list)
    nodes: np.ndarray = field(default_factory=lambda: np.zeros((0, 2)))


# ---------------------------------------------------------------- graph helpers


def resample(line: np.ndarray, h: float) -> np.ndarray:
    d = np.r_[0, np.cumsum(np.hypot(*np.diff(line, axis=0).T))]
    n = max(2, int(round(d[-1] / h)) + 1)
    s = np.linspace(0, d[-1], n)
    return np.c_[np.interp(s, d, line[:, 0]), np.interp(s, d, line[:, 1])]


def planarize(lines: list[np.ndarray], cls: list[str], snap: float = 1.0) -> Net:
    """Node all lines at their crossings; where two overlap the higher class wins."""
    geoms = np.array([sg.LineString(x) for x in lines])
    snapped = shapely.set_precision(geoms, snap / 10)
    # GEOS noding crashes on lines that rounding has emptied
    ok = (
        (shapely.get_type_id(snapped) == 1)
        & ~shapely.is_empty(snapped)
        & (shapely.length(snapped) > 0)
    )
    parts = shapely.get_parts(shapely.node(shapely.multilinestrings(list(snapped[ok]))))
    rank = np.array([CLASSES.index(k) for k in cls])
    tree = shapely.STRtree(geoms)
    votes = np.full((len(parts), 3), len(CLASSES) - 1)
    for k, f in enumerate((0.2, 0.5, 0.8)):
        m, g = tree.query(
            shapely.line_interpolate_point(parts, f, normalized=True),
            predicate="dwithin",
            distance=snap,
        )
        np.minimum.at(votes[:, k], m, rank[g])
    kind = np.median(votes, axis=1).astype(int)
    pieces = [shapely.get_coordinates(p) for p in parts]
    at = defaultdict(list)
    for i, x in enumerate(pieces):
        at[tuple(x[0])].append(i)
        at[tuple(x[-1])].append(i)
    through = {
        n: v
        for n, v in at.items()
        if len(v) == 2 and v[0] != v[1] and kind[v[0]] == kind[v[1]]
    }
    used = np.zeros(len(pieces), bool)
    out, oc = [], []
    for i in range(len(pieces)):
        if used[i]:
            continue
        used[i] = True
        line = pieces[i]
        for _ in range(2):  # extend past plain joints at one end, then the other
            while tuple(line[-1]) in through:
                j = next((k for k in through[tuple(line[-1])] if not used[k]), None)
                if j is None:
                    break
                used[j] = True
                y = (
                    pieces[j]
                    if tuple(pieces[j][0]) == tuple(line[-1])
                    else pieces[j][::-1]
                )
                line = np.vstack([line, y[1:]])
            line = line[::-1]
        if np.hypot(*np.diff(line, axis=0).T).sum() > snap:
            out.append(line)
            oc.append(CLASSES[kind[i]])
    return build_net(out, oc, snap)


def build_net(lines: list[np.ndarray], cls: list[str], snap: float = 1.0) -> Net:
    pts = np.array([q for x in lines for q in (x[0], x[-1])])
    tree = KDTree(pts)
    lab = np.full(len(pts), -1)
    nodes = []
    for i in range(len(pts)):
        if lab[i] < 0:
            near = [j for j in tree.query_ball_point(pts[i], snap) if lab[j] < 0]
            lab[near] = len(nodes)
            nodes.append(pts[near].mean(0))
    ends = [(int(lab[2 * i]), int(lab[2 * i + 1])) for i in range(len(lines))]
    keep = [i for i, (a, b) in enumerate(ends) if a != b or len(lines[i]) > 3]
    nodes = np.array(nodes)
    ls = []
    for i in keep:
        x = np.array(lines[i], float)
        x[0], x[-1] = nodes[ends[i][0]], nodes[ends[i][1]]
        ls.append(x)
    return Net(ls, [cls[i] for i in keep], [ends[i] for i in keep], nodes)


def incident(net: Net) -> dict[int, list[tuple[int, int]]]:
    """node -> [(edge, which end)]"""
    inc = defaultdict(list)
    for i, (a, b) in enumerate(net.ends):
        inc[a].append((i, 0))
        inc[b].append((i, 1))
    return inc


def heading(line: np.ndarray, end: int, reach: float = 120.0) -> np.ndarray:
    """Unit direction leaving the given end of the line."""
    x = line if end == 0 else line[::-1]
    d = np.hypot(*(x - x[0]).T)
    k = int(np.argmax(d >= reach)) or len(x) - 1
    v = x[k] - x[0]
    return v / max(np.hypot(*v), 1e-9)


def continuations(
    net: Net, max_turn: float = 50.0
) -> dict[tuple[int, int], tuple[int, int]]:
    """Pair edge ends that continue each other through a node (good continuation).

    Same-class pairs are preferred, so a motorway never hands its line to a side street.
    """
    pair = {}
    for es in incident(net).values():
        h = [heading(net.lines[e], k) for e, k in es]
        cand = []
        for a in range(len(es)):
            for b in range(a + 1, len(es)):
                turn = np.degrees(np.arccos(np.clip(-(h[a] @ h[b]), -1, 1)))
                if turn < max_turn or len(es) == 2:
                    ca, cb = (
                        CLASSES.index(net.cls[es[a][0]]),
                        CLASSES.index(net.cls[es[b][0]]),
                    )
                    cand.append((abs(ca - cb) * 25 + min(ca, cb) * 5 + turn, a, b))
        used = set()
        for _, a, b in sorted(cand):
            if a not in used and b not in used:
                used |= {a, b}
                pair[es[a]], pair[es[b]] = es[b], es[a]
    return pair


def relax(
    net: Net, stiffness: dict[str, float], h: float = 45.0, pin: set[int] | None = None
) -> Net:
    """Move the whole graph to minimise bending along strokes plus drift from where
    it was.

    ``stiffness`` is a wavelength in metres: wiggles shorter than about 2*pi*L vanish.
    """
    n0 = len(net.nodes)
    P = [net.nodes]
    idx = []
    k = n0
    for x, (a, b) in zip(net.lines, net.ends, strict=True):
        r = resample(x, h)
        if len(r) < 3:
            r = np.array([x[0], (x[0] + x[-1]) / 2, x[-1]])
        P.append(r[1:-1])
        idx.append(np.r_[a, np.arange(k, k + len(r) - 2), b])
        k += len(r) - 2
    P = np.vstack(P)
    trip = []
    for i, ix in enumerate(idx):
        seg = np.hypot(*np.diff(P[ix], axis=0).T).mean()
        L = min(stiffness[net.cls[i]], 0.45 * seg * (len(ix) - 1))
        trip += [
            (ix[j - 1], ix[j], ix[j + 1], (L / h) ** 2) for j in range(1, len(ix) - 1)
        ]
    for (e, ke), (f, kf) in continuations(net).items():
        if (e, ke) < (f, kf):
            a = idx[e][1] if ke == 0 else idx[e][-2]
            b = idx[f][1] if kf == 0 else idx[f][-2]
            L = min(stiffness[net.cls[e]], stiffness[net.cls[f]])
            trip.append((a, net.ends[e][ke], b, (L / h) ** 2))
    t = np.array(trip)
    m = np.arange(len(t))
    w = t[:, 3]
    B = sp.csr_matrix(
        (
            np.r_[w, -2 * w, w],
            (np.r_[m, m, m], np.r_[t[:, 0], t[:, 1], t[:, 2]].astype(int)),
        ),
        shape=(len(t), len(P)),
    )
    anchor = np.ones(len(P))
    for q in pin or ():
        anchor[q] = 1e4
    A = (B.T @ B + sp.diags(anchor)).tocsc()
    lu = spl.splu(A)
    Q = np.c_[lu.solve(anchor * P[:, 0]), lu.solve(anchor * P[:, 1])]
    return Net([Q[ix] for ix in idx], net.cls, net.ends, Q[:n0])


def collapse_short(net: Net, min_len: float) -> Net:
    """Merge junctions joined by an edge shorter than ``min_len`` into one junction."""
    while True:
        length = np.array([np.hypot(*np.diff(x, axis=0).T).sum() for x in net.lines])
        cand = [
            i
            for i in np.argsort(length)
            if length[i] < min_len and net.ends[i][0] != net.ends[i][1]
        ]
        inc = incident(net)
        cand = [
            i
            for i in cand
            if len(inc[net.ends[i][0]]) > 2 and len(inc[net.ends[i][1]]) > 2
        ]
        if not cand:
            return net
        i = cand[0]
        a, b = net.ends[i]
        mid = (net.nodes[a] + net.nodes[b]) / 2
        lines = []
        for j, x in enumerate(net.lines):
            if j == i:
                continue
            y = x.copy()
            for end, n in ((0, net.ends[j][0]), (-1, net.ends[j][1])):
                if n in (a, b):  # ease the shift in over the first few hundred metres
                    d = np.hypot(*(x - x[end]).T)
                    y += np.exp(-((d / (2 * min_len)) ** 2))[:, None] * (mid - x[end])
            # on a short road one end's shift reaches the other: pin both, or the road
            # comes loose from its junction
            for end, n in ((0, net.ends[j][0]), (-1, net.ends[j][1])):
                y[end] = mid if n in (a, b) else x[end]
            lines.append(y)
        net = build_net(lines, [c for j, c in enumerate(net.cls) if j != i], snap=1.0)


def prune_dangles(net: Net, min_len: float) -> Net:
    """Drop dead ends shorter than ``min_len`` until none are left."""
    while True:
        deg = defaultdict(int)
        for a, b in net.ends:
            deg[a] += 1
            deg[b] += 1
        keep = [
            i
            for i, (a, b) in enumerate(net.ends)
            if (deg[a] > 1 and deg[b] > 1)
            or np.hypot(*np.diff(net.lines[i], axis=0).T).sum() > min_len
        ]
        if len(keep) == len(net.lines):
            return net
        merged = planarize([net.lines[i] for i in keep], [net.cls[i] for i in keep])
        if len(merged.lines) == len(net.lines):
            return merged
        net = merged


# ---------------------------------------------------------------- motorways


def nuclei(t: Terrain, n: int, min_sep: float) -> tuple[np.ndarray, np.ndarray]:
    """Town centres: peaks of the town-scale density, heaviest first."""
    f = np.where(t.land_mask, t.broad, 0)
    r = max(1, int(min_sep / 2 / t.cell))
    pk = (f == ndi.maximum_filter(f, size=2 * r + 1)) & (f > 0)
    rc = np.argwhere(pk)
    mass = f[tuple(rc.T)]
    o = np.argsort(-mass)[:n]
    return t.to_world(rc[o]), mass[o]


def _skeleton_graph(mask: np.ndarray) -> list[np.ndarray]:
    import sknw

    g = sknw.build_sknw(skeletonize(mask).astype(np.uint16), multi=True)
    out = []
    for a, b, d in g.edges(data=True):
        p = np.vstack([g.nodes[a]["o"], d["pts"], g.nodes[b]["o"]]).astype(float)
        if len(p) > 3:
            out.append(p)
    return out


def motorways(
    t: Terrain, towns: np.ndarray, mass: np.ndarray, *, coarse: float = 60.0
) -> Net:
    """Link towns by a relative-neighbour graph plus a few relief links, sharing
    corridors.

    Each link is a least-cost path that prefers the edge of dense areas, may bridge
    water at
    a price, and is much cheaper along an already built motorway, so links merge.
    """
    z = max(1, int(round(coarse / t.cell)))
    land = t.land_mask[::z, ::z]
    dens = t.broad[::z, ::z]
    q = np.zeros_like(dens)
    q[land] = np.argsort(np.argsort(dens[land])) / max(land.sum(), 1)
    shore = ndi.distance_transform_edt(land) * t.cell * z
    cost = 1.0 + 7.0 * np.clip(q - 0.72, 0, None) / 0.28 + 1.5 * np.exp(-shore / 350)
    cost = np.where(land, cost, 9.0)
    cost = ndi.gaussian_filter(cost, 1.5)
    rc = np.round(t.to_grid(towns).T / z).astype(int)
    rc = np.clip(rc, 0, np.array(cost.shape) - 1)

    D = np.hypot(*(towns[:, None] - towns[None]).transpose(2, 0, 1))
    n = len(towns)
    links = []
    for i in range(n):
        for j in range(i + 1, n):
            block = np.maximum(D[i], D[j])
            block[[i, j]] = np.inf
            ratio = D[i, j] / block.min()
            if ratio < 1.0 or (
                ratio < 1.25 and mass[i] * mass[j] > np.median(mass) ** 2
            ):
                links.append((D[i, j] / np.sqrt(mass[i] * mass[j]) * mass.mean(), i, j))
    built = np.zeros(cost.shape, bool)
    for _, i, j in sorted(links):
        c = np.where(ndi.binary_dilation(built, iterations=1), cost * 0.25, cost)
        # corridors next to an existing motorway are taboo: join it or keep away
        near = ndi.binary_dilation(built, iterations=int(700 / (t.cell * z))) & ~built
        c = np.where(near, c * 1.8, c)
        mcp = MCP_Geometric(c)
        mcp.find_costs([tuple(rc[i])], [tuple(rc[j])])
        path = np.array(mcp.traceback(tuple(rc[j])))
        built[tuple(path.T)] = True
    paths = _skeleton_graph(ndi.binary_dilation(built, iterations=2))
    lines = [t.to_world(p * z) for p in paths]
    net = build_net(lines, ["motorway"] * len(lines), snap=coarse * 1.5)
    net = prune_dangles(net, 1500)
    net = trim_ends(net, "motorway", 1300)
    net = collapse_short(net, 700)
    net = relax(net, {"motorway": 420.0})
    return relax(net, {"motorway": 300.0})


# ---------------------------------------------------------------- arterials, style
# A: field


def direction_field(
    t: Terrain, mw: Net, seed: int, *, grid_m: float = 80.0, town_m: float = 2600.0
):
    """Smooth 4-way direction field: follows motorways and coast, else a per-town
    grid angle.
    """
    z = max(1, int(round(grid_m / t.cell)))
    shape = t.land_mask[::z, ::z].shape
    c = np.zeros((*shape, 2))
    wt = np.full(shape, 1e-3)
    rng = np.random.default_rng(seed)

    towns, _ = nuclei(t, 400, town_m)
    yy, xx = np.mgrid[: shape[0], : shape[1]]
    pos = t.to_world(np.c_[yy.ravel(), xx.ravel()] * z)
    _, who = KDTree(towns).query(pos)
    ang = rng.uniform(0, np.pi / 2, len(towns))[who].reshape(shape)
    base = 0.25
    c += base * np.stack([np.cos(4 * ang), np.sin(4 * ang)], -1)
    wt += base

    def splat(lines: list[np.ndarray], reach: float, w: float) -> None:
        num = np.zeros((*shape, 2))
        den = np.zeros(shape)
        for x in lines:
            x = resample(x, grid_m)
            v = np.diff(x, axis=0)
            a = np.arctan2(v[:, 1], v[:, 0])
            g = np.round(t.to_grid((x[1:] + x[:-1]) / 2) / z).astype(int)
            ok = (g[0] >= 0) & (g[1] >= 0) & (g[0] < shape[0]) & (g[1] < shape[1])
            np.add.at(
                num, (g[0][ok], g[1][ok]), np.c_[np.cos(4 * a), np.sin(4 * a)][ok]
            )
            np.add.at(den, (g[0][ok], g[1][ok]), 1.0)
        s = reach / (t.cell * z)
        num = np.stack([ndi.gaussian_filter(num[..., k], s) for k in (0, 1)], -1)
        den = ndi.gaussian_filter(den, s)
        m = den / (den.max() * 0.15 + 1e-12)
        k = np.clip(m, 0, 1)[..., None]
        c[:] = c * (1 - k * w) + k * w * num / (den[..., None] + 1e-12)

    coast = [np.asarray(p.exterior.coords) for p in t.land.geoms]
    splat(coast, 420, 0.8)
    splat(mw.lines, 420, 0.95)
    s = 380 / (t.cell * z)
    return np.stack([ndi.gaussian_filter(c[..., k], s) for k in (0, 1)]), z


def spacing_field(t: Terrain, mass: float, lo: float, hi: float) -> np.ndarray:
    f = ndi.gaussian_filter(t.fine, 200 / t.cell)
    return ndi.gaussian_filter(
        np.clip(np.sqrt(mass / np.maximum(f, 1e-9)), lo, hi), 150 / t.cell
    )


class _Occupied:
    """Points on existing roads with their direction, for the separation test."""

    def __init__(self, bucket: float) -> None:
        self.b = bucket
        self.d: dict[tuple[int, int], list[tuple[float, float, float, float]]] = (
            defaultdict(list)
        )

    def add(self, line: np.ndarray) -> None:
        v = np.gradient(line, axis=0)
        v /= np.maximum(np.hypot(*v.T), 1e-9)[:, None]
        for (x, y), (dx, dy) in zip(line, v, strict=True):
            self.d[int(x // self.b), int(y // self.b)].append((x, y, dx, dy))

    def blocked(self, p: np.ndarray, u: np.ndarray, r: float) -> bool:
        """Is a road running my way (within 45 degrees) closer than r?"""
        kx, ky = int(p[0] // self.b), int(p[1] // self.b)
        k = int(np.ceil(r / self.b))
        for a in range(kx - k, kx + k + 1):
            for c in range(ky - k, ky + k + 1):
                for x, y, dx, dy in self.d.get((a, c), ()):
                    if (x - p[0]) ** 2 + (y - p[1]) ** 2 < r * r and abs(
                        dx * u[0] + dy * u[1]
                    ) > 0.72:
                        return True
        return False


def field_arterials(
    t: Terrain,
    mw: Net,
    *,
    seed: int = 0,
    mass: float = 260.0,
    tiers: tuple[tuple[str, float], ...] = (
        ("primary", 4.0),
        ("secondary", 2.0),
        ("tertiary", 1.0),
    ),
) -> tuple[list[np.ndarray], list[str]]:
    """Evenly spaced streamlines of the direction field, coarse class first."""
    F, z = direction_field(t, mw, seed)
    S = spacing_field(t, mass, 330, 1500)
    step = 40.0
    occ = _Occupied(300.0)
    for x in mw.lines:
        occ.add(resample(x, step))
    land = prep(t.land.buffer(-60))
    rng = np.random.default_rng(seed)

    def direction(p: np.ndarray, u: np.ndarray) -> np.ndarray:
        g = (p - t.origin) / t.cell / z
        c = [
            ndi.map_coordinates(F[k], [[g[1]], [g[0]]], order=1, mode="nearest")[0]
            for k in (0, 1)
        ]
        a = np.arctan2(c[1], c[0]) / 4
        best = [
            np.array([np.cos(a + q), np.sin(a + q)])
            for q in (0, np.pi / 2, np.pi, -np.pi / 2)
        ]
        return max(best, key=lambda v: v @ u)

    def sep(p: np.ndarray) -> float:
        g = np.round((p - t.origin) / t.cell).astype(int)
        return float(
            S[min(max(g[1], 0), S.shape[0] - 1), min(max(g[0], 0), S.shape[1] - 1)]
        )

    def trace(p: np.ndarray, u: np.ndarray, k: float) -> np.ndarray:
        out = [p]
        for _ in range(900):
            v = direction(p, u)
            m = direction(p + v * step / 2, v)
            p = p + m * step
            u = m
            if not land.contains(sg.Point(p)) or occ.blocked(p, u, 0.55 * k * sep(p)):
                break
            if len(out) > 25 and np.hypot(*(p - out[0])) < 0.6 * k * sep(p):
                break
            out.append(p)
        return np.array(out)

    lines, cls = [], []
    rows, cols = np.nonzero(t.land_mask)
    for name, k in tiers:
        m = {"primary": 1500, "secondary": 4000, "tertiary": 9000}[name]
        pick = rng.choice(len(rows), min(m, len(rows)), replace=False)
        seeds = t.to_world(np.c_[rows[pick], cols[pick]])
        dens = t.sample(t.broad, seeds)
        heap = [(-d, i, 0) for i, d in enumerate(dens)] + [
            (-d, i, 1) for i, d in enumerate(dens)
        ]
        heapq.heapify(heap)
        while heap:
            _, i, fam = heapq.heappop(heap)
            p = seeds[i]
            u = direction(p, np.array([1.0, 0.0]))
            if fam:
                u = np.array([-u[1], u[0]])
            if not land.contains(sg.Point(p)) or occ.blocked(p, u, 0.95 * k * sep(p)):
                continue
            a, b = trace(p, u, k), trace(p, -u, k)
            x = np.vstack([b[::-1], a[1:]])
            if (len(x) - 1) * step < 1.4 * k * sep(p):
                continue
            occ.add(x)
            lines.append(x)
            cls.append(name)
    return lines, cls


def attach_ends(
    lines: list[np.ndarray], cls: list[str], others: list[np.ndarray], reach
) -> list[np.ndarray]:
    """Extend each loose end straight ahead to the next road, or trim it to its last
    crossing.
    """
    allg = [sg.LineString(x) for x in lines] + [sg.LineString(x) for x in others]
    tree = shapely.STRtree(allg)
    out = []
    for i, x in enumerate(lines):
        for end in (0, 1):
            y = x if end else x[::-1]
            u = y[-1] - y[max(-6, -len(y))]
            u = u / max(np.hypot(*u), 1e-9)
            ray = sg.LineString([y[-1], y[-1] + u * reach(y[-1])])
            hits = []
            for j in tree.query(ray, predicate="intersects"):
                if j != i:
                    for q in shapely.get_coordinates(ray.intersection(allg[j])):
                        hits.append((np.hypot(*(q - y[-1])), tuple(q)))
            hits = [h for h in hits if h[0] > 1]
            if hits:
                y = np.vstack([y, np.array(min(hits)[1]) + u * 2.0])
            x = y if end else y[::-1]
        out.append(x)
    return out


# ---------------------------------------------------------------- arterials, style
# B: organic


def organic_arterials(
    t: Terrain,
    mw: Net,
    *,
    seed: int = 0,
    mass: float = 300.0,
    rmin: float = 190.0,
    rmax: float = 900.0,
):
    """Gabriel graph over equal-mass centres; class comes from how many trips use an
    edge.
    """
    from .terrain import pick_centres

    c, rad = pick_centres(t, mass, rmin, rmax, seed)
    mwl = (
        shapely.union_all([sg.LineString(x) for x in mw.lines])
        if mw.lines
        else sg.Point()
    )
    ok = shapely.distance(shapely.points(c), mwl) > 0.6 * rad
    c = c[ok]
    tri = Delaunay(c)
    e = np.unique(
        np.sort(
            np.vstack(
                [
                    tri.simplices[:, [0, 1]],
                    tri.simplices[:, [1, 2]],
                    tri.simplices[:, [0, 2]],
                ]
            ),
            1,
        ),
        axis=0,
    )
    mid = (c[e[:, 0]] + c[e[:, 1]]) / 2
    r = np.hypot(*(c[e[:, 0]] - c[e[:, 1]]).T) / 2
    d, _ = KDTree(c).query(mid)
    e = e[d >= 0.93 * r]
    seg = shapely.linestrings(c[e])
    on = shapely.length(shapely.intersection(seg, t.land.buffer(40))) / shapely.length(
        seg
    )
    e = e[on > 0.97]
    g = nx.Graph()
    for a, b in e:
        g.add_edge(int(a), int(b), len=float(np.hypot(*(c[a] - c[b]))))
    # remove the longer arm of very acute corners
    for a in list(g):
        nb = sorted(g[a], key=lambda b: np.arctan2(*(c[b] - c[a])[::-1]))
        for u, v in zip(nb, nb[1:] + nb[:1], strict=False):
            if u != v and g.has_edge(a, u) and g.has_edge(a, v):
                p, q = c[u] - c[a], c[v] - c[a]
                ang = np.degrees(
                    np.arccos(np.clip(p @ q / np.hypot(*p) / np.hypot(*q), -1, 1))
                )
                w = u if g[a][u]["len"] > g[a][v]["len"] else v
                if ang < 42 and g.degree(w) > 2 and g.degree(a) > 2:
                    g.remove_edge(a, w)
    lines = [c[[a, b]] for a, b in g.edges]
    return lines, ["tertiary"] * len(lines)


def promote(net: Net, t: Terrain, *, primary: int = 70, secondary: int = 320) -> Net:
    """Class arterials by function: the routes that link town centres, then
    neighbourhoods.

    Neighbouring centres are joined by least-cost routes over the existing graph with
    a turn
    cost. A road that already carries a class is cheaper, so routes merge into
    continuous
    through roads and each class is connected by construction. Motorways keep their
    class
    and cost extra to enter, so towns still get a surface road between them.
    """
    n = len(net.lines)
    length = np.array([np.hypot(*np.diff(x, axis=0).T).sum() for x in net.lines])
    pair = continuations(net, 40)
    inc = incident(net)
    is_mw = np.array([k == "motorway" for k in net.cls])
    out: list[list[tuple[int, float]]] = [[] for _ in range(2 * n)]
    for i in range(n):
        for k in (0, 1):  # state 2i+k: on edge i, about to leave through end k
            for j, kj in inc[net.ends[i][k]]:
                if j != i:
                    turn = 10.0 if pair.get((i, k)) == (j, kj) else 650.0
                    out[2 * i + k].append(
                        (
                            2 * j + 1 - kj,
                            turn + (900.0 if is_mw[i] != is_mw[j] else 0.0),
                        )
                    )
    level = np.where(is_mw, 0, 3)
    art = np.flatnonzero(~is_mw)
    mids = np.array([x[len(x) // 2] for x in net.lines])
    tree = KDTree(mids[art])

    def route(src: int, dst: int, limit: float) -> list[int]:
        cost = length * np.where(is_mw, 1.3, np.where(level < 3, 0.45, 1.0))
        dist = {2 * src: 0.0, 2 * src + 1: 0.0}
        prev: dict[int, int] = {}
        heap = [(0.0, 2 * src), (0.0, 2 * src + 1)]
        while heap:
            d, s = heapq.heappop(heap)
            if d > dist[s] or d > limit:
                continue
            if s // 2 == dst:
                path = [s // 2]
                while s in prev:
                    s = prev[s]
                    path.append(s // 2)
                return path
            for v, turn in out[s]:
                nd = d + turn + cost[v // 2]
                if nd < dist.get(v, np.inf):
                    dist[v], prev[v] = nd, s
                    heapq.heappush(heap, (nd, v))
        return []

    for lev, count, sep in ((1, primary, 1500), (2, secondary, 650)):
        c, _ = nuclei(t, count, sep) if lev == 1 else _fine_centres(t, count, sep)
        at = art[tree.query(c)[1]]
        D = np.hypot(*(c[:, None] - c[None]).transpose(2, 0, 1))
        links = []
        for i in range(len(c)):
            for j in np.argsort(D[i])[1:9]:
                b = np.maximum(D[i], D[j])
                b[[i, j]] = np.inf
                if i < j and D[i, j] < 1.12 * b.min():
                    links.append((D[i, j], i, j))
        for d, i, j in sorted(links):
            for e in route(int(at[i]), int(at[j]), 3.5 * d + 2500):
                level[e] = min(level[e], lev) if not is_mw[e] else 0
    return Net(net.lines, [CLASSES[v] for v in level], net.ends, net.nodes)


def _fine_centres(t: Terrain, n: int, sep: float) -> tuple[np.ndarray, np.ndarray]:
    f = np.where(t.land_mask, ndi.gaussian_filter(t.fine, 180 / t.cell), 0)
    r = max(1, int(sep / 2 / t.cell))
    rc = np.argwhere((f == ndi.maximum_filter(f, size=2 * r + 1)) & (f > 0))
    m = f[tuple(rc.T)]
    o = np.argsort(-m)[:n]
    return t.to_world(rc[o]), m[o]


def hybrid_arterials(t: Terrain, mw: Net, *, seed: int = 0, mass: float = 260.0):
    """Organic main roads between towns, planned streets filling the cells between
    them.
    """
    ls, cl = organic_arterials(t, mw, seed=seed, mass=1500.0, rmin=450.0, rmax=1700.0)
    main = planarize(ls + mw.lines, cl + mw.cls, snap=2.0)
    main = prune_dangles(main, 600)
    main = relax(
        main,
        {"motorway": 250.0, "primary": 300.0, "secondary": 300.0, "tertiary": 300.0},
    )
    # tier them now so the fill cannot become a main road
    main = promote(main, t, primary=70, secondary=200)
    main.cls = ["secondary" if k == "tertiary" else k for k in main.cls]
    fl, fc = field_arterials(t, main, seed=seed, mass=mass, tiers=(("tertiary", 1.0),))
    S = spacing_field(t, mass, 330, 1500)
    fl = attach_ends(fl, fc, main.lines, lambda p: 1.3 * float(t.sample(S, p)[0]))
    return fl + [
        x for x, k in zip(main.lines, main.cls, strict=True) if k != "motorway"
    ], fc + [k for k in main.cls if k != "motorway"]


def chains(net: Net) -> list[tuple[np.ndarray, str]]:
    """Join same-class edges that continue each other, for drawing, naming and
    tiling.
    """
    pair = continuations(net, 60)
    seen: set[int] = set()
    out = []
    for i in range(len(net.lines)):
        if i in seen:
            continue
        seen.add(i)
        x = net.lines[i]
        for end in (1, 0):
            cur = (i, end)
            while (
                (nxt := pair.get(cur))
                and nxt[0] not in seen
                and net.cls[nxt[0]] == net.cls[i]
            ):
                j, k = nxt
                seen.add(j)
                y = net.lines[j] if k == 0 else net.lines[j][::-1]
                x = np.vstack([x, y[1:]]) if end == 1 else np.vstack([y[::-1], x[1:]])
                cur = (j, 1 - k)
        out.append((x, net.cls[i]))
    return out


def finish(net: Net, t: Terrain, dangle: float = 700.0) -> Net:
    """Last pass: node crossings that smoothing created, trim stubs, cut surface
    roads at the shore.
    """
    land = t.land.buffer(15)
    lines, cls = [], []
    for x, c in zip(net.lines, net.cls, strict=True):
        if c == "motorway":
            lines.append(x)
            cls.append(c)
            continue
        for g in shapely.get_parts(sg.LineString(x).intersection(land)):
            if g.geom_type == "LineString" and g.length > 5:
                lines.append(shapely.get_coordinates(g))
                cls.append(c)
    net = prune_dangles(planarize(lines, cls, snap=2.0), dangle)
    net = join_components(join_ends(net, "motorway", 2600))
    net = relax(
        net, {"motorway": 250.0, "primary": 200.0, "secondary": 120.0, "tertiary": 90.0}
    )
    net = prune_dangles(planarize(net.lines, net.cls, snap=2.0), dangle)
    net = settle_ends(collapse_short(demote_stubs(net, "motorway"), 150.0), t)
    for _ in range(3):  # a rounded corner may cross a neighbour, which adds a joint
        net = round_corners(net)
        net = prune_dangles(planarize(net.lines, net.cls, snap=2.0), 60.0)
    return square_ends(open_triangles(net))


def _arms_gap(net: Net, es: list[tuple[int, int]]) -> dict[int, float]:
    """The angle from each arm of a junction to its nearest neighbour."""
    h = [heading(net.lines[e], k, 80.0) for e, k in es]
    a = np.degrees([np.arctan2(v[1], v[0]) for v in h])
    d = np.abs((a[:, None] - a[None] + 180) % 360 - 180) + 999 * np.eye(len(a))
    return {e: float(g) for (e, _), g in zip(es, d.min(1), strict=True)}


def square_ends(net: Net, sharp: float = 52.0) -> Net:
    """Turn a minor road that meets another at a sharp angle so that it joins squarely
    a little further along. Junctions of five arms and more are taken apart the same
    way."""
    for _ in range(4):
        inc = incident(net)
        lines = [x.copy() for x in net.lines]
        length = [sg.LineString(x).length for x in lines]
        busy: set[int] = set()
        moved = 0
        for es in sorted(inc.values(), key=lambda v: -len(v)):
            if len(es) < 3 or busy & {e for e, _ in es}:
                continue
            limit = 100.0 if len(es) > 4 else sharp
            minor = ("tertiary", "secondary") if len(es) > 4 else ("tertiary",)
            h = {e: heading(lines[e], k, 80.0) for e, k in es}
            if len(h) < len(es):
                continue
            pairs = []
            for e, k in es:
                for f, kf in es:
                    if f == e or net.cls[e] not in minor:
                        continue
                    g = np.degrees(np.arccos(np.clip(h[e] @ h[f], -1, 1)))
                    if g < limit:
                        pairs.append(
                            (g - 200 * (net.cls[e] == "tertiary"), e, k, f, kf)
                        )
            for _, e, k, f, kf in sorted(pairs):
                x = lines[e][::-1] if k else lines[e]
                y = sg.LineString(lines[f][::-1] if kf else lines[f])
                gx = sg.LineString(x)
                minor_road = net.cls[e] == "tertiary"
                reach = min(260.0 if minor_road else 600.0, 0.6 * length[e])
                a = np.array(gx.interpolate(reach).coords[0])
                at = y.project(sg.Point(a))
                far = 0.6 * y.length if minor_road else min(130.0, 0.6 * y.length)
                at = float(np.clip(at, min(70.0, far), far))
                if y.length < 130 or reach < 90:
                    continue
                q = np.array(y.interpolate(at).coords[0])
                d = np.r_[0, np.cumsum(np.hypot(*np.diff(x, axis=0).T))]
                turn = np.array(gx.interpolate(0.75 * reach).coords[0])
                w = np.linspace(0, 1, 8)[:, None]
                bend = (1 - w) ** 2 * q + 2 * w * (1 - w) * (q + turn) / 2 + w**2 * a
                z = np.vstack([bend, x[d > reach + 5]])
                if len(z) < 9 or sg.LineString(bend).crosses(y):
                    z = np.vstack([q, x[d > reach + 5]])
                    if len(z) < 2:
                        continue
                lines[e] = z[::-1] if k else z
                busy |= {v for v, _ in es}
                moved += 1
                break
        if not moved:
            break
        net = planarize(lines, net.cls, snap=2.0)
        net = prune_dangles(net, 60.0)
    return net


def tie_loose_ends(net: Net, reach: float = 45.0) -> Net:
    """Join streets that stop just short of a road, and drop any piece still alone."""
    lines = [x.copy() for x in net.lines]
    geo = [sg.LineString(x) for x in lines]
    tree = shapely.STRtree(geo)
    for es in incident(net).values():
        if len(es) != 1:
            continue
        e, k = es[0]
        p = lines[e][-1] if k else lines[e][0]
        near = [
            (geo[j].distance(sg.Point(p)), j)
            for j in tree.query(sg.Point(p).buffer(reach))
            if j != e
        ]
        if near and min(near)[0] < reach:
            g = geo[min(near)[1]]
            q = np.array(g.interpolate(g.project(sg.Point(p))).coords[0])
            q += (q - p) / max(np.hypot(*(q - p)), 1e-9)
            lines[e] = np.vstack([lines[e], q] if k else [q, lines[e]])
    net = planarize(lines, net.cls, snap=2.0)
    g = nx.Graph()
    g.add_edges_from(net.ends)
    main = max([set(c) for c in nx.connected_components(g)], key=len)
    keep = [i for i, (a, _) in enumerate(net.ends) if a in main]
    return build_net([net.lines[i] for i in keep], [net.cls[i] for i in keep])


def open_triangles(net: Net, sharp: float = 40.0, most: float = 2.5e6) -> Net:
    """Take out minor roads that make triangular districts, needle-sharp corners or
    junctions of five arms and more. ``subdivide`` then lays square streets there.

    Real cities have triangles too, but as small leftovers: 1 to 5 % of the land
    between main roads.
    """
    for _ in range(12):
        inc = incident(net)
        lines = [sg.LineString(x) for x in net.lines]
        faces = shapely.get_parts(
            shapely.polygonize([shapely.node(shapely.multilinestrings([lines]))])
        )
        tree = shapely.STRtree(faces)
        mid = shapely.line_interpolate_point(lines, 0.5, normalized=True)
        is_tri = triangular(faces) & (shapely.area(faces) > 8000)
        gap: dict[int, float] = {}
        many = set()
        for es in inc.values():
            if len(es) < 3:
                continue
            for e, g in _arms_gap(net, es).items():
                gap[e] = min(gap.get(e, 180.0), g)
                if len(es) > 4:
                    many.add(e)
        cand = []
        for e, c in enumerate(net.cls):
            a, b = net.ends[e]
            if c != "tertiary" or len(inc[a]) < 3 or len(inc[b]) < 3:
                continue
            two = tree.query(mid[e].buffer(1.0), predicate="intersects")
            if len(two) != 2:
                continue
            both = shapely.union_all(faces[two].tolist()).buffer(0)
            if both.geom_type != "Polygon" or both.area > most:
                continue
            solid = both.area / both.convex_hull.area
            if solid < 0.72:
                continue
            better = int(is_tri[two].sum()) - int(triangular([both])[0])
            gain = 2.0 * better + (gap.get(e, 180) < sharp) + (e in many) + solid - 1
            if gain > 0.5:
                cand.append((gain, e, set(two.tolist()), {a, b}))
        cand.sort(key=lambda z: -z[0])
        used: set[int] = set()
        joints: set[int] = set()
        drop = set()
        for _, e, fs, ab in cand:  # one change per face and joint in each pass
            if used & fs or joints & ab:
                continue
            used |= fs
            joints |= ab
            drop.add(e)
        if not drop:
            break
        keep = [i for i in range(len(net.lines)) if i not in drop]
        net = planarize([net.lines[i] for i in keep], [net.cls[i] for i in keep])
    return net


def trim_ends(net: Net, cls: str, cut: float) -> Net:
    """Shorten dead-end roads of one class: a motorway stops at the edge of a town,
    not its middle.
    """
    deg = np.bincount(np.ravel(net.ends), minlength=len(net.nodes))
    lines = []
    for x, k, (a, b) in zip(net.lines, net.cls, net.ends, strict=True):
        g = sg.LineString(x)
        lo, hi = (cut if deg[a] == 1 else 0.0), (cut if deg[b] == 1 else 0.0)
        if k == cls and lo + hi > 0 and g.length > lo + hi + cut:
            x = shapely.get_coordinates(substring(g, lo, g.length - hi))
        lines.append(x)
    return build_net(lines, net.cls, snap=1.0)


def _nearest_link(a, b) -> np.ndarray:
    return shapely.get_coordinates(shapely.shortest_line(a, b))


def demote_stubs(net: Net, cls: str, longest: float = 400.0) -> Net:
    """Give a short dead-end piece of one class the class of the road it runs into."""
    kinds = list(net.cls)
    deg = np.zeros(len(net.nodes), int)
    for k, (a, b) in zip(net.cls, net.ends, strict=True):
        if k == cls:
            deg[a] += 1
            deg[b] += 1
    inc = incident(net)
    for i, (a, b) in enumerate(net.ends):
        if kinds[i] != cls or min(deg[a], deg[b]) > 1:
            continue
        if sg.LineString(net.lines[i]).length > longest:
            continue
        tip = a if deg[a] == 1 else b
        other = [net.cls[j] for j, _ in inc[tip] if j != i and net.cls[j] != cls]
        kinds[i] = min(other, key=CLASSES.index, default="tertiary")
    return Net(net.lines, kinds, net.ends, net.nodes)


def join_ends(net: Net, cls: str, reach: float) -> Net:
    """Carry each dead end of one class on to a road ahead of it, as a primary road."""
    deg = np.bincount(np.ravel(net.ends), minlength=len(net.nodes))
    pts = [resample(x, 60.0) for x in net.lines]
    own = np.repeat(np.arange(len(pts)), [len(x) for x in pts])
    pts = np.concatenate(pts)
    extra = []
    for i, (k, ends) in enumerate(zip(net.cls, net.ends, strict=True)):
        for e, n in enumerate(ends):
            if k != cls or deg[n] != 1:
                continue
            ahead = -heading(net.lines[i], e, 400.0)
            v = pts - net.nodes[n]
            d = np.hypot(*v.T) + 1e-6
            cost = np.where(own == i, np.inf, d * (1 + 2.0 * (1 - v @ ahead / d)))
            j = int(np.argmin(cost))
            if d[j] < reach:
                extra.append(np.array([net.nodes[n], pts[j]]))
    return planarize(net.lines + extra, net.cls + ["primary"] * len(extra), snap=2.0)


def join_components(net: Net, min_len: float = 2500.0) -> Net:
    """Bridge every sizeable separate network to the main one, shortest gap first;
    drop scraps.
    """
    g = nx.Graph()
    g.add_edges_from(net.ends)
    label = {n: i for i, c in enumerate(nx.connected_components(g)) for n in c}
    groups = defaultdict(list)
    for i, (a, _) in enumerate(net.ends):
        groups[label[a]].append(i)
    geo = {
        k: shapely.multilinestrings([sg.LineString(net.lines[i]) for i in v])
        for k, v in groups.items()
    }
    main = max(geo, key=lambda k: geo[k].length)
    keep = list(groups[main])
    joined, extra = geo.pop(main), []
    geo = {k: v for k, v in geo.items() if v.length > min_len}
    while geo:
        k = min(geo, key=lambda k: shapely.distance(geo[k], joined))
        extra.append(_nearest_link(geo[k], joined))
        joined = shapely.union(joined, geo.pop(k))
        keep += groups[k]
    return planarize(
        [net.lines[i] for i in keep] + extra,
        [net.cls[i] for i in keep] + ["primary"] * len(extra),
        snap=2.0,
    )


def bad_ends(net: Net, t: Terrain) -> tuple[list[int], list[int]]:
    """Nodes where a motorway runs out on nothing or a minor road, and edges with an
    end in open water."""
    inc = incident(net)
    motor = []
    for n, es in inc.items():
        cs = [net.cls[e] for e, _ in es]
        if cs.count("motorway") == 1 and "primary" not in cs:
            motor.append(n)
    land = t.land.buffer(30.0)  # streets may overshoot the shore by a few metres
    dry = shapely.contains_xy(land, net.nodes[:, 0], net.nodes[:, 1])
    wet = [e for e, ab in enumerate(net.ends) if not all(dry[k] for k in ab)]
    return motor, wet


def settle_ends(net: Net, t: Terrain) -> Net:
    """A motorway spur that leads to no main road is a main road itself, and a bridge
    that never lands is dropped. No other line moves, so a finished fill stays valid."""
    cls = list(net.cls)
    motor, wet = bad_ends(net, t)
    inc = incident(net)
    for n in motor:
        while True:
            on = [(e, k) for e, k in inc[n] if cls[e] == "motorway"]
            was = [net.cls[e] for e, _ in inc[n]]
            # stop at a real interchange, even if other spurs into it went first
            if len(on) != 1 or "primary" in was or was.count("motorway") > 2:
                break
            e = on[0][0]
            cls[e] = "primary"
            a, b = net.ends[e]
            n = b if n == a else a
    keep = [i for i in range(len(cls)) if i not in set(wet)]
    return build_net([net.lines[i] for i in keep], [cls[i] for i in keep])


CORNER_M = {"motorway": 600.0, "primary": 260.0, "secondary": 140.0}


def corners(net: Net, least: float) -> list[tuple[float, int, str, list]]:
    """Joints where a major road carries on but turns by more than ``least`` degrees."""
    out = []
    for n, es in incident(net).items():
        for c in CORNER_M:
            s = [(e, k) for e, k in es if net.cls[e] == c]
            if len(s) == 2 and s[0][0] != s[1][0]:
                u, v = (heading(net.lines[e], k, 120.0) for e, k in s)
                turn = 180 - np.degrees(np.arccos(np.clip(u @ v, -1, 1)))
                if turn > least:
                    out.append((float(turn), n, c, s))
    return out


def round_corners(net: Net, least: float = 25.0) -> Net:
    """Carry a major road round its corner in a curve; the junction moves on to it."""
    lines = [x.copy() for x in net.lines]
    done = set()
    order = {c: i for i, c in enumerate(CORNER_M)}
    inc = incident(net)
    for _, n, c, two in sorted(corners(net, least), key=lambda z: (order[z[2]], -z[0])):
        if n in done:
            continue
        done.add(n)
        length = [sg.LineString(lines[e]).length for e, _ in two]
        s = min(CORNER_M[c], *(0.42 * v for v in length))
        rest, at = [], []
        for e, k in two:  # oriented so that the corner comes last
            x = lines[e] if k else lines[e][::-1]
            g = sg.LineString(x)
            d = np.r_[0, np.cumsum(np.hypot(*np.diff(x, axis=0).T))]
            q = np.array(g.interpolate(g.length - s).coords[0])
            rest.append(np.vstack([x[d < g.length - s - 1e-6], q]))
            at.append(q)
        p = net.nodes[n]
        w = np.linspace(0, 1, 13)[:, None]
        curve = (1 - w) ** 2 * at[0] + 2 * w * (1 - w) * p + w**2 * at[1]
        mid = curve[6]
        for (e, k), r, half in zip(
            two, rest, (curve[1:7], curve[-2:5:-1]), strict=True
        ):
            x = np.vstack([r, half])
            lines[e] = x if k else x[::-1]
        for e, k in inc[n]:
            if (e, k) in two:
                continue
            x = lines[e]
            d = np.hypot(*(x - x[-k]).T)
            y = x + np.exp(-((d / max(s, 1.0)) ** 2))[:, None] * (mid - x[-k])
            y[-k], y[k - 1] = mid, x[k - 1]  # the far end stays on its own junction
            lines[e] = y
    return build_net(lines, net.cls)


def meander(
    net: Net,
    t: Terrain,
    waves: tuple[tuple[float, float], ...] = ((2300.0, 100.0), (650.0, 24.0)),
    seed: int = 5,
) -> Net:
    """Bend the whole network with one smooth field, as if it had grown round hills.

    Every road moves with the ground under it, so junctions stay joined and no roads
    start to cross. ``waves`` are (wavelength, swing) in metres. Planned centres bend
    less, and nothing moves at the shore.
    """
    rng = np.random.default_rng(seed)
    z = max(1, int(round(60.0 / t.cell)))
    land = t.land_mask[::z, ::z]
    h = t.cell * z
    push = np.zeros((2, *land.shape))
    off = np.ones(land.shape, bool)
    for x, c in zip(net.lines, net.cls, strict=True):
        if c == "motorway":
            r, q = np.round(t.to_grid(resample(x, h / 2)) / z).astype(int)
            ok = (r >= 0) & (q >= 0) & (r < land.shape[0]) & (q < land.shape[1])
            off[r[ok], q[ok]] = False
    calm = np.clip(ndi.distance_transform_edt(off) * h / 700.0 - 0.1, 0, 1)
    for wave, swing in waves:
        n = ndi.gaussian_filter(
            rng.standard_normal((2, *land.shape)), (0, wave / 4.4 / h, wave / 4.4 / h)
        )
        n *= swing / (n.std() * 1.4)
        push += n if wave > 1000 else n * calm  # a motorway takes only the long bends
    dense = ndi.gaussian_filter(t.fine[::z, ::z], 400 / h)
    town = np.clip(dense / np.quantile(dense[land], 0.97), 0, 1)
    shore = np.clip(ndi.distance_transform_edt(land) * h / 500.0, 0, 1)
    push *= shore**2 * (3 - 2 * shore) * (1 - 0.6 * town)
    lines = []
    for x in net.lines:
        y = resample(x, 35.0)
        y[0], y[-1] = x[0], x[-1]
        g = np.asarray(t.to_grid(y), float).reshape(2, -1) / z
        lines.append(
            y
            + np.stack(
                [
                    ndi.map_coordinates(push[k], g, order=1, mode="nearest")
                    for k in (0, 1)
                ],
                1,
            )
        )
    return build_net(lines, net.cls)
