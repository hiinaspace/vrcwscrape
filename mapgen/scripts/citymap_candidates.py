"""Build the regional-road candidates on one layout and draw them."""

import argparse
import pickle
import time
from pathlib import Path

import numpy as np

from mapgen.citymap import draw, fill, roads, terrain

ap = argparse.ArgumentParser()
ap.add_argument("coords", type=Path)
ap.add_argument("out", type=Path)
ap.add_argument("--styles", default="field,organic,hybrid")
ap.add_argument("--towns", type=int, default=45)
ap.add_argument("--hinterland", type=float, default=0.0)
ap.add_argument("--gap", type=float, default=900.0)
a = ap.parse_args()
a.out.mkdir(parents=True, exist_ok=True)
t0 = time.time()


def tick(m):
    print(f"{time.time() - t0:6.1f}s {m}", flush=True)


xy = terrain.compact_islands(terrain.scale_to_metres(np.load(a.coords)), gap=a.gap)
np.save(a.out / "xy.npy", xy)
t = terrain.build_terrain(xy, hinterland_m=a.hinterland)
tick(
    f"terrain {t.fine.shape} cell {t.cell:.0f} m, "
    f"land {t.land.area / 1e6:.0f} km2 in {len(t.land.geoms)} parts"
)
towns, mass = roads.nuclei(t, a.towns, 2200)
mw = roads.motorways(t, towns, mass)
tick(f"motorways {len(mw.lines)} edges")
for style in a.styles.split(","):
    if style == "field":
        ls, cl = roads.field_arterials(t, mw)
        tick(f"field lines {len(ls)}")
        gap = roads.spacing_field(t, 260, 330, 1500)
        ls = roads.attach_ends(
            ls, cl, mw.lines, lambda p, gap=gap: 1.3 * float(t.sample(gap, p)[0])
        )
    elif style == "hybrid":
        ls, cl = roads.hybrid_arterials(t, mw)
        tick(f"hybrid lines {len(ls)}")
    else:
        ls, cl = roads.organic_arterials(t, mw)
        tick(f"organic lines {len(ls)}")
    net = roads.planarize(ls + mw.lines, cl + mw.cls, snap=2.0)
    net = roads.prune_dangles(net, 400)
    net = roads.relax(
        net, {"motorway": 250.0, "primary": 150.0, "secondary": 120.0, "tertiary": 90.0}
    )
    if style != "hybrid":
        net = roads.promote(net, t)
        net = roads.relax(
            net,
            {"motorway": 250.0, "primary": 260.0, "secondary": 180.0, "tertiary": 90.0},
        )
    (a.out / f"{style}-rough.pkl").write_bytes(pickle.dumps((t, net, towns, mass)))
    net = roads.finish(net, t)
    tick(f"finished {len(net.lines)}")
    net = roads.meander(fill.subdivide(t, net, xy), t)
    n = {k: net.cls.count(k) for k in roads.CLASSES}
    tick(f"{style} net {len(net.lines)} edges {n}")
    (a.out / f"{style}.pkl").write_bytes(pickle.dumps((t, net, towns, mass)))
    draw.draw(a.out / f"{style}-all.png", t, net)
    draw.draw(a.out / f"{style}-region.png", t, net, centre=towns[0], width_m=16000)
    draw.draw(a.out / f"{style}-town.png", t, net, centre=towns[0], width_m=6000)
    tick("drawn")
