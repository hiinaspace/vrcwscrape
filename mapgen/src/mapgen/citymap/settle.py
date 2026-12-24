"""Give new worlds a place on a finished map without moving anyone."""

from __future__ import annotations

import numpy as np
import shapely
import shapely.affinity as sa
from scipy.spatial import KDTree


def settle(
    want: np.ndarray, host: np.ndarray, lots: np.ndarray, reach: float = 150.0
) -> np.ndarray:
    """For each newcomer, in order: the index of the vacant lot it takes, or -1 when
    none is left within ``reach`` metres and it moves into its host's building.

    ``want`` is where the newcomer would like to be and ``host`` the building there; a
    newcomer whose host already took in others still tries for a lot of its own first.
    """
    if len(want) != len(host):
        raise ValueError("one host for each newcomer")
    out = np.full(len(want), -1)
    if not len(lots):
        return out
    free = np.ones(len(lots), bool)
    near = KDTree(lots).query_ball_point(want, reach, return_sorted=False)
    for i, js in enumerate(near):
        js = np.array([j for j in js if free[j]], int)
        if len(js):
            j = js[np.argmin(((lots[js] - want[i]) ** 2).sum(1))]
            out[i], free[j] = j, False
    return out


GAP_M = 5.0  # between neighbouring houses


def gaps(
    pads: np.ndarray,
    lots: np.ndarray,
    blocks: np.ndarray,
    most: int = 3,
    taken: np.ndarray | None = None,
) -> tuple[np.ndarray, np.ndarray]:
    """Room for another house beside each house, on the same lot and along the street.

    Returns the new footprints and the index of the lot each one is on. A new house is
    a copy of the one next to it, moved sideways, so it keeps the line of the street.
    It stays clear of the footprints in ``taken`` and of the other new ones.
    """
    tree = shapely.STRtree(blocks)
    mid = shapely.centroid(pads)
    near = np.zeros(len(pads), int)
    i, j = tree.query_nearest(mid, all_matches=False)
    near[i] = j
    out, on = [], []
    for k in np.flatnonzero(shapely.area(lots) > 2.5 * shapely.area(pads)):
        ring = blocks[near[k]].exterior
        c = np.array(mid[k].coords[0])
        front = np.array(ring.interpolate(ring.project(mid[k])).coords[0]) - c
        box = shapely.get_coordinates(shapely.minimum_rotated_rectangle(pads[k]))
        if len(box) < 4 or np.hypot(*front) < 1e-6:
            continue
        e = np.diff(box[:3], axis=0)
        size = np.hypot(*e.T)
        if size.min() < 5.0:  # a sliver is no model for a house
            continue
        side = np.argmin(np.abs(e @ front) / size)
        step = e[side] * (1 + GAP_M / size[side])
        yard = shapely.buffer(lots[k], -1.0)
        for way in (1, -1):
            for n in range(1, most + 1):
                g = sa.translate(pads[k], *(way * n * step))
                if not yard.contains(g):
                    break
                out.append(g)
                on.append(k)
    new, src = np.array(out, object), np.array(on, int)
    if not len(new):
        return new, src
    ok = np.ones(len(new), bool)
    if taken is not None:
        i, _ = shapely.STRtree(taken).query(new, predicate="dwithin", distance=2.0)
        ok[i] = False
    i, j = shapely.STRtree(new).query(new, predicate="dwithin", distance=2.0)
    for a, b in zip(i[j < i], j[j < i], strict=True):  # the earlier one stays
        ok[a] &= not ok[b]
    return new[ok], src[ok]
