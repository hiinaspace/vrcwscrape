"""Static map pictures in a plain web-map style, for looking at a layout before
tiling it.
"""

from __future__ import annotations

import matplotlib

matplotlib.use("Agg")
import matplotlib.patheffects as pe
import matplotlib.pyplot as plt
import numpy as np
import shapely
from matplotlib.collections import LineCollection, PatchCollection
from matplotlib.patches import PathPatch
from matplotlib.path import Path

WATER, LAND, URBAN, PARK = "#a9d3de", "#f3f1ea", "#e9e6df", "#cbe6c3"
# class: (casing colour, fill colour, base width px, narrowest view in metres that
# shows it)
STYLE = {
    "tertiary": ("#d5d1c8", "#ffffff", 1.7, 21000),
    "secondary": ("#cfcabd", "#ffffff", 2.6, 34000),
    "primary": ("#dcb96a", "#fce9ae", 3.3, 1e9),
    "motorway": ("#c98a2e", "#f8bd5a", 4.6, 1e9),
}
ROAD_M = {"tertiary": 12.0, "secondary": 16.0, "primary": 20.0, "motorway": 30.0}
STREET_M = 8.0


def streets(net, districts) -> np.ndarray:
    """Side streets: the edges districts share, without those that line a main road."""
    road = shapely.union_all(
        [
            shapely.buffer(shapely.linestrings(x), ROAD_M[k] / 2 + 3)
            for x, k in zip(net.lines, net.cls, strict=True)
        ]
    )
    edges = shapely.union_all([shapely.boundary(d) for d in districts], grid_size=0.05)
    return shapely.get_parts(shapely.line_merge(shapely.difference(edges, road)))


def _patch(poly: shapely.Polygon) -> PathPatch:
    rings = [poly.exterior, *poly.interiors]
    v = np.vstack([np.asarray(r.coords) for r in rings])
    c = np.concatenate(
        [
            [Path.MOVETO] + [Path.LINETO] * (len(r.coords) - 2) + [Path.CLOSEPOLY]
            for r in rings
        ]
    )
    return PathPatch(Path(v, c))


def _fill(ax, geom, z, **kw) -> None:
    ps = [
        _patch(p)
        for p in shapely.get_parts(geom)
        if p.geom_type == "Polygon" and not p.is_empty
    ]
    if ps:
        ax.add_collection(PatchCollection(ps, zorder=z, **kw))


def draw_streets(ax, lines, width_m: float, px: int = 1500) -> None:
    lw = max(STREET_M * 0.72 * px / width_m, 0.45)
    xs = [shapely.get_coordinates(g) for g in lines]
    if width_m < 6500:
        ax.add_collection(
            LineCollection(xs, colors="#d3cec3", linewidths=lw + 1.0, zorder=7)
        )
    ax.add_collection(
        LineCollection(xs, colors="white", linewidths=lw, zorder=8, capstyle="round")
    )


def draw(
    path,
    terrain,
    net,
    *,
    centre=None,
    width_m: float = 0.0,
    px=(1500, 1000),
    labels=(),
    title=None,
    extra=None,
):
    """Render a view ``width_m`` metres wide centred on ``centre``."""
    b = terrain.land.bounds
    if centre is None:
        centre = ((b[0] + b[2]) / 2, (b[1] + b[3]) / 2)
        width_m = max(b[2] - b[0], (b[3] - b[1]) * px[0] / px[1]) * 1.04
    h = width_m * px[1] / px[0]
    box = shapely.box(
        centre[0] - width_m / 2,
        centre[1] - h / 2,
        centre[0] + width_m / 2,
        centre[1] + h / 2,
    )
    fig = plt.figure(figsize=(px[0] / 100, px[1] / 100), dpi=100)
    ax = fig.add_axes((0, 0, 1, 1))
    ax.set_xlim(box.bounds[0], box.bounds[2])
    ax.set_ylim(box.bounds[1], box.bounds[3])
    ax.set_facecolor(WATER)
    ax.set_xticks([])
    ax.set_yticks([])
    _fill(ax, terrain.land, 1, facecolor=LAND, edgecolor="#8fbecb", linewidth=0.8)
    # built-up tint: a smooth contour of density, like the grey of cities on a road map
    f = terrain.fine
    z = max(1, int(width_m / px[0] / terrain.cell))
    ys = terrain.origin[1] + np.arange(0, f.shape[0], z) * terrain.cell
    xs = terrain.origin[0] + np.arange(0, f.shape[1], z) * terrain.cell
    from scipy import ndimage as ndi

    g = ndi.gaussian_filter(f, 150 / terrain.cell)[::z, ::z]
    ax.contourf(
        xs,
        ys,
        g,
        levels=[7e-4, 1.8e-3, 1],
        colors=[URBAN, "#dedad2"],
        zorder=2,
        antialiased=True,
    )
    if extra:
        extra(ax, box, width_m)
    pt = 0.72 * px[0] / width_m  # points per metre at 100 dpi
    grow = np.clip((26000 / width_m) ** 0.45, 0.55, 2.6)
    lines = {k: [] for k in STYLE}
    from .roads import chains

    for x, k in chains(net):
        if (
            x[:, 0].max() > box.bounds[0]
            and x[:, 0].min() < box.bounds[2]
            and x[:, 1].max() > box.bounds[1]
            and x[:, 1].min() < box.bounds[3]
        ):
            lines[k].append(x)
    for zc, (k, (case, fill, w, maxw)) in enumerate(STYLE.items()):
        if width_m > maxw or not lines[k]:
            continue
        w = max(w * grow, ROAD_M[k] * pt)
        kw = dict(capstyle="round", joinstyle="round")
        ax.add_collection(
            LineCollection(
                lines[k], colors=case, linewidths=w + 1.1, zorder=10 + zc * 0.1, **kw
            )
        )
        ax.add_collection(
            LineCollection(lines[k], colors=fill, linewidths=w, zorder=11 + zc, **kw)
        )
    for (x, y), text, size in labels:
        ax.text(
            x,
            y,
            text,
            fontsize=size,
            ha="center",
            va="center",
            zorder=30,
            color="#3c3c3c",
            fontfamily=["Noto Sans CJK JP", "DejaVu Sans"],
            fontweight="medium",
            clip_on=True,
            path_effects=[pe.withStroke(linewidth=2.6, foreground="white")],
        )
    if title:
        ax.text(
            0.01,
            0.985,
            title,
            transform=ax.transAxes,
            va="top",
            fontsize=13,
            zorder=40,
            bbox=dict(fc="white", ec="none", alpha=0.85),
        )
    fig.savefig(path)
    plt.close(fig)
