"""Fill every cell of a road graph with streets and lots; write two parquet tables.

    uv run python scripts/citymap_fill.py <src> <style> <out> <workers> \\
        [previous fill or -] [worlds.parquet]

With a previous fill (its folder also holds the ``<style>.pkl`` it was made from), cells
whose outline and worlds are unchanged are copied, not computed again.
With a table of worlds (``created_at``, in edition row order) spare lots are laid out,
mostly where worlds arrived in the last year. A copied cell keeps the lots it had,
vacant ones too, so use both only when the previous fill had the same spare lots. Cells
with lots too small for a house are always computed again.
"""

import pickle
import sys
import time
from pathlib import Path

import numpy as np
import polars as pl
import shapely

from mapgen.citymap import fill

src, style, out, workers = (
    Path(sys.argv[1]),
    sys.argv[2],
    Path(sys.argv[3]),
    sys.argv[4],
)
out.mkdir(parents=True, exist_ok=True)
t, net, _, _ = pickle.loads((src / f"{style}.pkl").read_bytes())
xy, visits = np.load(src / "xy.npy"), np.load(src / "visits.npy")
cs = fill.cells(t, net)
t0 = time.time()
known = {}
if len(sys.argv) > 5 and sys.argv[5] != "-":
    prev = Path(sys.argv[5])
    t_old, net_old, _, _ = pickle.loads((prev / f"{style}.pkl").read_bytes())
    lots_of, blocks_of = {}, {}
    q = pl.read_parquet(prev / "lots.parquet")
    lot, pad = shapely.from_wkb(q["lot"]), shapely.from_wkb(q["pad"])
    for k, (i, r, kind) in enumerate(q.select("cell", "row", "kind").iter_rows()):
        lots_of.setdefault(i, []).append(
            {"row": r, "kind": kind, "lot": lot[k], "pad": pad[k]}
        )
    q = pl.read_parquet(prev / "districts.parquet")
    for i, g in zip(q["cell"], shapely.from_wkb(q["geom"]), strict=True):
        blocks_of.setdefault(i, []).append(g)
    for i, c in enumerate(fill.cells(t_old, net_old)):
        ls = lots_of.get(i, [])
        if any(
            x["kind"] in ("lot", "vacant") and x["lot"].area < fill.TINY_M2 for x in ls
        ):
            continue
        rows = np.array([x["row"] for x in ls if x["row"] >= 0], np.int64)
        known[fill.cell_key(c, rows)] = {
            "lots": ls,
            "districts": blocks_of[i],
            "streets": [],
            "err": None,
            "s": 0.0,
        }
spare = None
if len(sys.argv) > 6:
    made = pl.read_parquet(sys.argv[6], columns=["created_at"])["created_at"]
    made = made.to_numpy().astype("datetime64[s]")
    near = shapely.STRtree(cs).query_nearest(shapely.points(xy), all_matches=False)
    who = np.zeros(len(xy), int)
    who[near[0]] = near[1]
    late = made > np.nanmax(made) - np.timedelta64(365, "D")
    spare = fill.spare_lots(
        np.bincount(who, minlength=len(cs)),
        np.bincount(who[late], minlength=len(cs)),
    )
    print("spare lots", spare.sum(), "most in one cell", spare.max())
res = fill.fill(t, cs, xy, visits, workers=int(workers), known=known, spare=spare)
print("cells computed", sum(r["s"] > 0 for r in res), "copied", len(res), "total")
lots = [
    (r["i"], q["row"], q["kind"], q["lot"], q["pad"]) for r in res for q in r["lots"]
]
pl.DataFrame(
    {
        "cell": [q[0] for q in lots],
        "row": [q[1] for q in lots],
        "kind": [q[2] for q in lots],
        "lot": shapely.to_wkb([q[3] for q in lots]).tolist(),
        "pad": shapely.to_wkb([q[4] for q in lots]).tolist(),
    }
).write_parquet(out / "lots.parquet")
ds = [(r["i"], d) for r in res for d in r["districts"]]
pl.DataFrame(
    {"cell": [d[0] for d in ds], "geom": shapely.to_wkb([d[1] for d in ds]).tolist()}
).write_parquet(out / "districts.parquet")
s = np.array([r["s"] for r in res])
rows = np.array([q[1] for q in lots])
print(
    f"{len(cs)} cells {len(xy)} worlds {time.time() - t0:.0f}s wall "
    f"cpu {s.sum():.0f}s max {s.max():.0f}s; "
    f"placed {len(np.unique(rows[rows >= 0]))}; districts {len(ds)}; "
    f"failed cells {sum(bool(r['err']) for r in res)}",
    sorted({r["err"] for r in res if r["err"]})[:5],
)
