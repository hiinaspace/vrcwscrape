"""Geometric checks on a road graph: the defects S named, as numbers.

Targets come from docs/city-map/2026-12-23-regional-roads-research.md (OSM
measurements).
"""

from __future__ import annotations

from collections import Counter, defaultdict

import numpy as np
import shapely
import shapely.geometry as sg

from .roads import CLASSES, Net, bad_ends, chains, corners, heading, incident, resample
from .terrain import Terrain


def road_checks(t: Terrain, net: Net) -> dict[str, float]:
    ch = [(x, c) for x, c in chains(net) if len(x) > 2]
    out: dict[str, float] = {}
    length = {c: 0.0 for c in CLASSES}
    turn = defaultdict(float)
    kinks = defaultdict(int)
    for x, c in ch:
        r = resample(x, 50.0)
        v = np.diff(r, axis=0)
        h = np.degrees(np.abs(np.diff(np.unwrap(np.arctan2(v[:, 1], v[:, 0])))))
        length[c] += 50.0 * len(v)
        turn[c] += h.sum()
        kinks[c] += int((h > 25).sum())
    total = sum(length.values())
    for c in CLASSES:
        km = max(length[c] / 1000, 1e-9)
        out[f"{c}_share"] = length[c] / total
        out[f"{c}_turn_deg_per_km"] = turn[c] / km
        out[f"{c}_kinks_per_100km"] = kinks[c] / km * 100
    # doubled roads: points with another road close by, running the same way, not at
    # a junction
    P, U, ii = [], [], []
    for i, x in enumerate(net.lines):
        r = resample(x, 40.0)
        v = np.gradient(r, axis=0)
        P.append(r)
        U.append(v / np.maximum(np.hypot(*v.T), 1e-9)[:, None])
        ii.append(np.full(len(r), i))
    P, U, ii = np.vstack(P), np.vstack(U), np.concatenate(ii)
    from scipy.spatial import KDTree

    away = KDTree(net.nodes).query(P)[0] > 150
    pr = KDTree(P).query_pairs(90, output_type="ndarray")
    m = (
        (ii[pr[:, 0]] != ii[pr[:, 1]])
        & away[pr].all(1)
        & (np.abs((U[pr[:, 0]] * U[pr[:, 1]]).sum(1)) > 0.87)
    )
    out["doubled_share"] = len(np.unique(pr[m])) / len(P)
    geoms = [sg.LineString(x) for x in net.lines]
    tr = shapely.STRtree(geoms)
    a, b = tr.query(geoms, predicate="crosses")
    out["unnoded_crossings"] = int((a < b).sum())
    inc = incident(net)
    deg = Counter(len(v) for v in inc.values())
    j = sum(v for k, v in deg.items() if k > 2)
    out["junctions"] = j
    out["three_way_share"] = deg[3] / max(j, 1)
    out["dead_ends"] = deg[1]
    motor, wet = bad_ends(net, t)
    out["major_corners_over_60deg"] = len(corners(net, 60.0))
    out["motorway_ends_on_minor"] = len(motor)
    out["roads_ending_in_water"] = len(wet)
    sharp = 0
    for es in inc.values():
        h = [heading(net.lines[e], k, 60) for e, k in es]
        sharp += any(
            h[p] @ h[q] > np.cos(np.radians(30))
            for p in range(len(h))
            for q in range(p)
        )
    out["junctions_under_30deg"] = sharp
    art = [g for g, c in zip(geoms, net.cls, strict=True) if c != "motorway"]
    out["surface_road_in_water"] = 1 - sum(
        g.intersection(t.land).length for g in art
    ) / sum(g.length for g in art)
    import networkx as nx

    G = nx.Graph(net.ends)
    out["components"] = nx.number_connected_components(G)
    return {k: round(v, 4) if isinstance(v, float) else v for k, v in out.items()}


def thin_blocks(blocks: np.ndarray, width: float = 30.0, length: float = 250.0):
    """Blocks that are long strips; bundles of them read as parallel frontage roads."""
    eff = 2 * shapely.area(blocks) / shapely.length(blocks)
    return (eff < width) & (shapely.length(blocks) > 2 * length)
