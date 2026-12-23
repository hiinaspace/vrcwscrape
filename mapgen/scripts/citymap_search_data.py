"""Files the map page loads on demand: names, positions, exact nearest worlds.

All are in edition row order and only valid together: the manifest holds a hash of that
order, and the nearest lists are rebuilt whenever it changes. Nearest worlds use the
search site's method (exact cosine over the 768-d vectors), so both show the same ones.
"""

import hashlib
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import polars as pl
import shapely

M = 111319.49079327358
K = 12
data, fill_dir, out = map(Path, sys.argv[1:4])
out.mkdir(parents=True, exist_ok=True)
d = pl.read_parquet(
    data / "public-v2.parquet", columns=["world_id", "name", "author_name", "visits"]
)
homes = pl.read_parquet(fill_dir / "lots.parquet").filter(pl.col("row") >= 0)
at = np.zeros((len(d), 2), np.float32)
pads = shapely.from_wkb(homes["pad"])
at[homes["row"].to_numpy()] = shapely.get_coordinates(shapely.centroid(pads)) / M
at.tofile(out / "at.f32")
(out / "worlds.json").write_text(
    json.dumps(
        {
            "id": d["world_id"].to_list(),
            "n": d["name"].to_list(),
            "a": d["author_name"].to_list(),
            "v": d["visits"].to_list(),
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
)
vectors = data / "gemma2_full_f16.npy"
key = hashlib.sha256("\n".join(d["world_id"].to_list()).encode())
key.update(f"{vectors.stat().st_size} {K}".encode())
manifest = {"rows": len(d), "k": K, "order": key.hexdigest()}
stamp = out / "manifest.json"
same = stamp.exists() and json.loads(stamp.read_text()) == manifest
if same and (out / "near.u32").exists():
    print("nearest worlds are current")
    sys.exit()
stamp.unlink(missing_ok=True)  # written last, so a half-made bundle has none
t0 = time.time()
ids = pl.read_parquet(data / "ids.parquet").with_row_index("vec")
row = d.select("world_id").join(ids, on="world_id", how="left", maintain_order="left")
assert row["vec"].null_count() == 0
X = np.load(vectors, mmap_mode="r")[row["vec"].to_numpy()].astype(np.float32)
X /= np.linalg.norm(X, axis=1, keepdims=True)
near = np.empty((len(X), K), np.uint32)
STEP = 1024


def block(i):
    s = X[i : i + STEP] @ X.T
    s[np.arange(len(s)), np.arange(i, i + len(s))] = -2
    top = np.argpartition(s, -K, axis=1)[:, -K:]
    order = np.argsort(-np.take_along_axis(s, top, 1), axis=1)
    near[i : i + STEP] = np.take_along_axis(top, order, 1)


# one BLAS thread each: the partition step is as slow as the product, so split by rows
with ThreadPoolExecutor(int(sys.argv[4])) as ex:
    for n, _ in enumerate(ex.map(block, range(0, len(X), STEP)), 1):
        if n % 40 == 0:
            print(f"{n * STEP} rows {time.time() - t0:.0f}s", flush=True)
near.tofile(out / "near.u32")
stamp.write_text(json.dumps(manifest))
print(f"nearest worlds {time.time() - t0:.0f}s")
