"""Fill every cell of a road graph with streets and lots; write two parquet tables."""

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
res = fill.fill(t, cs, xy, visits, workers=int(workers))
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
