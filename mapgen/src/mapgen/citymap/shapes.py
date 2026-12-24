"""Shapes of blocks and districts that make a street map look artificial."""

import numpy as np
import shapely


def thin_blocks(blocks: np.ndarray, width: float = 30.0, length: float = 250.0):
    """Blocks that are long strips; bundles of them read as parallel frontage roads."""
    eff = 2 * shapely.area(blocks) / shapely.length(blocks)
    return (eff < width) & (shapely.length(blocks) > 2 * length)


def corner_count(p, tol: float = 12.0, least: float = 35.0) -> int:
    """Corners of a block that turn by more than ``least`` degrees."""
    x = shapely.get_coordinates(p.exterior.simplify(tol))[:-1]
    if len(x) < 3:
        return 0
    a, b = x - np.roll(x, 1, 0), np.roll(x, -1, 0) - x
    d = np.arctan2(b[:, 1], b[:, 0]) - np.arctan2(a[:, 1], a[:, 0])
    d = (d + np.pi) % (2 * np.pi) - np.pi
    return int((np.degrees(np.abs(d)) > least).sum())


def triangular(polys) -> np.ndarray:
    """Which blocks read as triangles or lenses: three corners or fewer, and pointed."""
    out = np.zeros(len(polys), bool)
    for i, p in enumerate(polys):
        box = p.minimum_rotated_rectangle.area
        out[i] = corner_count(p) <= 3 and p.area < 0.68 * max(box, 1e-9)
    return out
