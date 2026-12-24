"""Bring a map up to date with a newer snapshot; nobody on it moves.

    uv run python scripts/citymap_update.py <edition> <new data dir> <new edition> \\
        [--most-gone 0.05] [--most-new 0.05]

An edition holds ``rows.parquet`` (``world_id`` in row order), ``hybrid.pkl`` (land and
roads) and ``fill/``. The data dir holds ``public-v2.parquet``, ``ids.parquet`` and
``gemma2_full_f16.npy``, as the search site's refresh writes them. The new edition is
a new folder, and appears only when every check passes.
"""

import argparse
import shutil
import time
from pathlib import Path

import numpy as np
import polars as pl
import shapely

from mapgen.citymap import update

ap = argparse.ArgumentParser()
ap.add_argument("edition", type=Path)
ap.add_argument("data", type=Path)
ap.add_argument("out", type=Path)
ap.add_argument("--most-gone", type=float, default=0.05)
ap.add_argument("--most-new", type=float, default=0.05)
a = ap.parse_args()
t0 = time.time()
if a.out.exists():
    raise SystemExit(f"{a.out} exists; an update never writes over an edition")
old = pl.read_parquet(a.edition / "rows.parquet")["world_id"]
d = pl.read_parquet(
    a.data / "public-v2.parquet", columns=["world_id", "created_at", "visits"]
)
new = d["world_id"]
fresh = np.flatnonzero(~new.is_in(old.implode()).to_numpy())
gone = int((~old.is_in(new.implode())).sum())
print(f"{len(old)} worlds, {gone} gone, {len(fresh)} new")
if gone > a.most_gone * len(old) or len(fresh) > a.most_new * len(old):
    raise SystemExit("too much has changed for one update: is the snapshot whole?")
fresh = fresh[np.argsort(d["created_at"].to_numpy()[fresh], kind="stable")]

ids = pl.read_parquet(a.data / "ids.parquet").with_row_index("vec")
vec = d.select("world_id").join(ids, on="world_id", how="left", maintain_order="left")
if vec.height != d.height or vec["vec"].null_count():
    raise SystemExit("every world needs exactly one vector")
X = np.load(a.data / "gemma2_full_f16.npy", mmap_mode="r")[vec["vec"].to_numpy()]
X = X.astype(np.float32)
X /= np.linalg.norm(X, axis=1, keepdims=True)
K = 20
settled = np.setdiff1d(np.arange(len(new)), fresh)
near = np.empty((len(fresh), K), np.int64)
for i in range(0, len(fresh), 512):
    s = X[fresh[i : i + 512]] @ X[settled].T
    near[i : i + 512] = settled[np.argpartition(-s, K, axis=1)[:, :K]]

was = pl.read_parquet(a.edition / "fill/lots.parquet")
blocks = shapely.from_wkb(pl.read_parquet(a.edition / "fill/districts.parquet")["geom"])
now = update.welcome(update.carry(was, old, new), fresh, near, blocks)
bad = update.faults(was, now, old, new)
if bad:
    raise SystemExit("; ".join(bad))

part = a.out.with_name(a.out.name + ".part")
shutil.rmtree(part, ignore_errors=True)
(part / "fill").mkdir(parents=True)
now.write_parquet(part / "fill/lots.parquet")
shutil.copy(a.edition / "fill/districts.parquet", part / "fill")
shutil.copy(a.edition / "hybrid.pkl", part)
d.select("world_id").write_parquet(part / "rows.parquet")
homes = now.filter(pl.col("row") >= 0).sort("row")
pads = shapely.from_wkb(homes["pad"])
np.save(part / "xy.npy", shapely.get_coordinates(shapely.centroid(pads)))
np.save(part / "visits.npy", d["visits"].fill_null(0).to_numpy())
part.rename(a.out)
crowd = homes.group_by("pad").len()["len"]
mine = homes.filter(pl.col("row").is_in(fresh.tolist())).select("pad")
alone = mine.join(homes.group_by("pad").len(), on="pad").filter(pl.col("len") == 1)
print(
    f"nobody moved; {alone.height} newcomers alone, {len(fresh) - alone.height} share;"
    f" biggest building {crowd.max()}; vacant lots"
    f" {(was['kind'] == 'vacant').sum()} -> {(now['kind'] == 'vacant').sum()};"
    f" {time.time() - t0:.0f}s"
)
