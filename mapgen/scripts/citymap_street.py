"""Fill the cells around one point with streets and lots, and draw close views."""

import pickle
import sys
import time
from pathlib import Path

import numpy as np
import shapely
from scipy import ndimage as ndi

from mapgen.citymap import draw, fill

src, style, out = Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3])
half = float(sys.argv[4])
workers = int(sys.argv[5])
labels = pickle.loads(Path(sys.argv[6]).read_bytes()) if len(sys.argv) > 6 else {}
out.mkdir(parents=True, exist_ok=True)
t, net, towns, mass = pickle.loads((src / f"{style}.pkl").read_bytes())
xy = np.load(src / "xy.npy")
visits = np.load(src / "visits.npy")
f = ndi.gaussian_filter(t.fine, 900 / t.cell)
c = t.to_world(np.array([np.unravel_index(np.argmax(f), f.shape)]))[0]
cache = out / "fill.pkl"
if cache.exists():
    c, res = pickle.loads(cache.read_bytes())
else:
    cs = fill.cells(t, net)
    box = shapely.box(c[0] - half, c[1] - half * 0.7, c[0] + half, c[1] + half * 0.7)
    cs = [p for p in cs if p.intersects(box)]
    idx = np.flatnonzero(
        shapely.intersects(shapely.union_all(cs).buffer(20), shapely.points(xy))
    )
    t0 = time.time()
    res = fill.fill(t, cs, xy[idx], visits[idx], workers=workers)
    s = np.array([r["s"] for r in res])
    print(
        f"{len(cs)} cells {len(idx)} worlds in {time.time() - t0:.0f}s wall, "
        f"cpu {s.sum():.0f}s max {s.max():.0f}s; errors",
        [r["err"] for r in res if r["err"]][:5],
    )
    for r in res:  # row numbers back to the whole table
        for q in r["lots"]:
            q["row"] = int(idx[q["row"]]) if q["row"] >= 0 else -1
    cache.write_bytes(pickle.dumps((c, res)))

lots = [q for r in res for q in r["lots"]]
green = [q["lot"] for q in lots if q["kind"] != "lot" and q["lot"].area > 60]
pads = [p for q in lots if q["kind"] == "lot" for p in shapely.get_parts(q["pad"])]
side = draw.streets(net, [d for r in res for d in r["districts"]])


def extra(ax, bx, w):
    draw._fill(ax, green, 5, facecolor=draw.PARK, edgecolor="none")
    if w < 4000:
        style = {"facecolor": "#cfcac0", "edgecolor": "#b9b3a7"}
        draw._fill(ax, pads, 6, linewidth=0.5 if w < 1500 else 0, **style)
    draw.draw_streets(ax, side, w)


for name, w in (("d5km", 5000), ("d2km", 2000), ("d800m", 800)):
    draw.draw(
        out / f"{name}.png",
        t,
        net,
        centre=c,
        width_m=w,
        extra=extra,
        labels=labels.get(name, ()),
    )
