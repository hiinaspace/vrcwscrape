"""Density, land and centres for the whole-map city layout.

Frame: map units are metres. Points are scaled so the mean density inside land is
``WORLDS_PER_KM2`` (about what one lot per world plus streets needs).
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import shapely
import shapely.geometry as sg
from scipy import ndimage as ndi
from skimage import measure


@dataclass
class Terrain:
    """Raster fields on a square grid; ``world = origin + cell * (col, row)``."""

    origin: np.ndarray
    cell: float
    fine: np.ndarray  # worlds per m^2, street-scale bandwidth
    broad: np.ndarray  # worlds per m^2, town-scale bandwidth
    land_mask: np.ndarray
    land: sg.MultiPolygon

    def to_grid(self, xy: np.ndarray) -> np.ndarray:
        """World xy to fractional (row, col), shaped for map_coordinates."""
        g = (np.atleast_2d(xy) - self.origin) / self.cell
        return g[:, ::-1].T

    def sample(self, field: np.ndarray, xy: np.ndarray) -> np.ndarray:
        return ndi.map_coordinates(field, self.to_grid(xy), order=1, mode="nearest")

    def to_world(self, rc: np.ndarray) -> np.ndarray:
        return self.origin + np.asarray(rc, float)[:, ::-1] * self.cell


def _rings_to_polygons(
    mask: np.ndarray, origin: np.ndarray, cell: float, blur: float
) -> sg.MultiPolygon:
    f = ndi.gaussian_filter(np.pad(mask.astype(np.float32), 2), blur)
    rings = [
        sg.Polygon(origin + (c[:, ::-1] - 2) * cell)
        for c in measure.find_contours(f, 0.5)
        if len(c) > 8
    ]
    rings.sort(key=lambda p: -p.area)
    out = sg.Polygon()
    for r in rings:  # even-odd: a ring inside land is a lake
        r = shapely.make_valid(r)
        out = (
            out.difference(r)
            if out.contains(r.representative_point())
            else out.union(r)
        )
    parts = [p for p in getattr(out, "geoms", [out]) if p.geom_type == "Polygon"]
    return sg.MultiPolygon(parts)


def build_terrain(
    xy: np.ndarray,
    *,
    grid: int = 1400,
    fine_m: float = 90.0,
    broad_m: float = 330.0,
    water_quantile: float = 0.012,
    min_island_worlds: int = 5,
    hinterland_m: float = 0.0,
) -> Terrain:
    """Rasterise points and cut land where the town-scale density is not negligible."""
    pad = 2500.0
    lo, hi = xy.min(0) - pad, xy.max(0) + pad
    cell = float((hi - lo).max() / grid)
    shape = np.ceil((hi - lo) / cell).astype(int)[::-1] + 1
    rc = ((xy - lo) / cell)[:, ::-1]
    h = np.zeros(shape, np.float32)
    np.add.at(h, tuple(np.round(rc).astype(int).T), 1.0)
    fine = ndi.gaussian_filter(h, fine_m / cell) / cell**2
    broad = ndi.gaussian_filter(h, broad_m / cell) / cell**2
    at = ndi.map_coordinates(broad, rc.T, order=1)
    # fractal noise on the cut gives headlands and coves instead of round blobs
    cut = np.quantile(at, water_quantile) * np.exp(1.1 * _fractal(broad.shape, cell))
    mask = broad > cut
    mask |= ndi.gaussian_filter(h, 130 / cell) / cell**2 > 6e-5
    if hinterland_m:  # countryside: everything within reach of a settlement is land
        reach = ndi.distance_transform_edt(~mask) * cell
        mask = reach < hinterland_m * np.exp(0.45 * _fractal(broad.shape, cell, 11))
    r = max(1, round(220 / cell))
    yy, xx = np.ogrid[-r : r + 1, -r : r + 1]
    mask = ndi.binary_closing(mask, xx**2 + yy**2 <= r * r)
    lab, n = ndi.label(mask)
    worlds = ndi.sum(h, lab, np.arange(n + 1))
    keep = worlds >= min_island_worlds
    keep[0] = False
    mask = keep[lab]
    holes, m = ndi.label(~mask)
    size = ndi.sum(np.ones_like(h), holes, np.arange(m + 1)) * cell**2
    small = size < 6e5  # ponds under 0.6 km^2 are noise in the density, not lakes
    small[0] = False
    mask |= small[holes]
    land = _rings_to_polygons(mask, lo, cell, blur=max(1.5, 110 / cell))
    return Terrain(lo, cell, fine, broad, mask, land)


def scale_to_metres(xy: np.ndarray, lot_m2: float = 700.0) -> np.ndarray:
    """Scale raw DR coordinates so the median world has ``lot_m2`` of ground to
    itself.
    """
    from scipy.spatial import KDTree

    xy = np.asarray(xy, float) - np.median(xy, 0)
    d, _ = KDTree(xy).query(xy, k=17)
    area = np.pi * d[:, 16] ** 2 / 16
    return xy * np.sqrt(lot_m2 / np.median(area))


def compact_islands(
    xy: np.ndarray, gap: float = 900.0, link: float = 520.0, rounds: int = 400
) -> np.ndarray:
    """Slide whole clusters toward the middle until straits are about ``gap`` wide.

    Distances between separate clusters carry almost no meaning in the projection,
    but the
    side a cluster lies on does, so clusters move rigidly along their bearing to the
    centre.
    """
    from scipy.sparse import coo_matrix
    from scipy.sparse.csgraph import connected_components
    from scipy.spatial import KDTree

    tree = KDTree(xy)
    pr = tree.query_pairs(link, output_type="ndarray") if len(xy) < 20000 else None
    if (
        pr is None
    ):  # thin out first: one point per 150 m cell is enough to find clusters
        key = np.floor(xy / 150).astype(np.int64)
        _, first, inv = np.unique(key, axis=0, return_index=True, return_inverse=True)
        sub = xy[first]
        pr = KDTree(sub).query_pairs(link, output_type="ndarray")
        _, lab = connected_components(
            coo_matrix((np.ones(len(pr)), pr.T), shape=(len(sub),) * 2), directed=False
        )
        lab = lab[inv.ravel()]
    else:
        _, lab = connected_components(
            coo_matrix((np.ones(len(pr)), pr.T), shape=(len(xy),) * 2), directed=False
        )
    size = np.bincount(lab)
    big = np.flatnonzero(size >= 5)  # smaller groups slide in on their own too
    # stragglers travel with the nearest big cluster
    core = np.isin(lab, big)
    _, nn = KDTree(xy[core]).query(xy)
    lab = lab[core][nn]
    ids = big[np.argsort(-size[big])]
    out = xy.copy()
    placed = np.unique(np.round(xy[lab == ids[0]] / 100), axis=0) * 100
    hub = xy[lab == ids[0]].mean(0)
    cen = {i: xy[lab == i].mean(0) for i in ids}
    for i in sorted(ids[1:], key=lambda i: np.hypot(*(cen[i] - hub))):
        mine = np.unique(np.round(xy[lab == i] / 100), axis=0) * 100
        tr = KDTree(placed)
        shift = np.zeros(2)
        for _ in range(rounds):
            d, j = tr.query(mine + shift)
            k = int(np.argmin(d))
            if d[k] <= gap:
                break
            to_near = placed[j[k]] - (mine[k] + shift)
            to_hub = hub - (cen[i] + shift)
            u = to_near / np.hypot(*to_near) + 0.8 * to_hub / max(np.hypot(*to_hub), 1)
            shift += u / np.hypot(*u) * min(400.0, max(20.0, (d[k] - gap) * 0.6))
        out[lab == i] += shift
        placed = np.vstack([placed, mine + shift])
    return out


def _fractal(shape: tuple[int, ...], cell: float, seed: int = 7) -> np.ndarray:
    rng = np.random.default_rng(seed)
    f = np.zeros(shape, np.float32)
    for wave, amp in ((1500, 1.0), (700, 0.6), (320, 0.35)):
        g = ndi.gaussian_filter(
            rng.standard_normal(shape).astype(np.float32), wave / cell / 4
        )
        f += amp * g / g.std()
    return f / f.std()


def pick_centres(
    t: Terrain, mass_per_centre: float, rmin: float, rmax: float, seed: int = 0
):
    """Variable-density Poisson-disc centres, densest first, each serving ~equal mass.

    Returns (n, 2) world coordinates and the disc radius of each.
    """
    rng = np.random.default_rng(seed)
    rows, cols = np.nonzero(t.land_mask)
    step = max(1, int(rmin / t.cell / 3))
    sel = (rows % step == 0) & (cols % step == 0)
    rc = np.c_[rows[sel], cols[sel]]
    dens = ndi.gaussian_filter(t.fine, rmin / t.cell / 2)[rc[:, 0], rc[:, 1]]
    rad = np.clip(np.sqrt(mass_per_centre / np.maximum(dens, 1e-9) / np.pi), rmin, rmax)
    p = t.to_world(rc + rng.uniform(-0.5, 0.5, rc.shape) * step)
    order = np.argsort(-dens * rng.uniform(0.9, 1.1, len(dens)))
    b = rmax
    buckets: dict[tuple[int, int], list[int]] = {}
    out: list[int] = []
    for i in order:
        k = (int(p[i, 0] // b), int(p[i, 1] // b))
        near = [
            j
            for a in (-1, 0, 1)
            for c in (-1, 0, 1)
            for j in buckets.get((k[0] + a, k[1] + c), ())
        ]
        if near:
            d = np.hypot(*(p[near] - p[i]).T)
            if (d < 0.9 * (rad[near] + rad[i])).any():
                continue
        out.append(i)
        buckets.setdefault(k, []).append(i)
    return p[out], rad[out]
